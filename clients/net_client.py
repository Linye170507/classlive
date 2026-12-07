"""客户端共用网络层：连接、收发线程、心跳、断线重连、会话认领。

约束：
- 绝不阻塞 UI 主线程：所有回调都在网络线程中触发，UI 必须只把事件塞进 queue；
- 重连退避 1s / 2s / 4s，最多 5 次；重连成功后自动重发 JOIN(token)，
  RESYNC 统一由各客户端的 WELCOME 分支发出（携带本地 pending 的 qid），避免同一轮重连发两次。
"""

from __future__ import annotations

import logging
import random
import socket
import threading
import time
import uuid

from protocol import framing, messages
from protocol.errors import E_AUTH_FAILED, IncompleteFrame, ProtocolError

log = logging.getLogger("classlive.net")

RECV_CHUNK = 8192
# P0-3：指数退避 + full jitter。全班同时掉线时，随机化把重连尖峰摊平。
RECONNECT_BASE_S = 1.0
RECONNECT_CAP_S = 8.0
RECONNECT_ATTEMPTS = 5
RECONNECT_MIN_S = 0.2


class NetClient:
    def __init__(
        self,
        host: str,
        port: int,
        room_id: str,
        *,
        heartbeat_s: int = 10,
        auto_reconnect: bool = True,
        on_message=None,
        on_state=None,
        connect_timeout: float = 3.0,
    ):
        self.host = host
        self.port = int(port)
        self.room_id = room_id
        self.heartbeat_s = heartbeat_s
        self.auto_reconnect = auto_reconnect
        self.connect_timeout = connect_timeout

        self._message_callbacks: list = []
        self._state_callbacks: list = []
        if on_message is not None:
            self._message_callbacks.append(on_message)
        if on_state is not None:
            self._state_callbacks.append(on_state)

        self._lock = threading.RLock()
        self._send_lock = threading.Lock()
        self._sock: socket.socket | None = None
        self._connected = threading.Event()
        self._closed = threading.Event()
        self._recv_thread: threading.Thread | None = None
        self._heartbeat_thread: threading.Thread | None = None
        self._heartbeat_stop = threading.Event()
        self._reconnect_thread: threading.Thread | None = None
        self._reconnecting = False
        self._identity: dict | None = None
        # G2：重连的「成功」只能由服务端 WELCOME 确认，TCP 建连 + 发 JOIN 不算。
        self._awaiting_welcome = False
        self._welcome_event = threading.Event()
        self._welcome_error = 0
        # 最近一次收到服务端字节的时刻：心跳线程据此判断「连接其实已经死了」
        self._last_rx = time.monotonic()
        # v1.24：SUSPECT 预警只发一次，恢复后复位，避免每秒刷提示
        self._suspect_warned = False

    # ------------------------------------------------------------------ public API
    @property
    def is_connected(self) -> bool:
        return self._connected.is_set()

    def on_message(self, callback) -> None:
        self._message_callbacks.append(callback)

    def on_state(self, callback) -> None:
        self._state_callbacks.append(callback)

    def connect(self) -> bool:
        if self._closed.is_set():
            return False
        if self.is_connected:
            return True
        try:
            sock = socket.create_connection((self.host, self.port), timeout=self.connect_timeout)
        except OSError as exc:
            log.warning("连接 %s:%s 失败: %s", self.host, self.port, exc)
            self._emit_state("connect_failed", str(exc))
            return False

        sock.settimeout(None)
        self._last_rx = time.monotonic()
        with self._lock:
            self._sock = sock
            self._connected.set()
        self._start_recv_thread(sock)
        self._emit_state("connected", f"{self.host}:{self.port}")
        return True

    def join(
        self,
        student_id: str,
        nickname: str,
        role: str,
        token: str | None = None,
        code: str = "",
    ) -> bool:
        """记录身份并发送 JOIN；重连时用同一 token 认领旧会话。

        `code`（v1.24）：可选的课堂口令，只在服务端配置了 `student.code` 时被校验；
        客户端无条件带上不会影响默认（未启用）的部署。
        """
        self._identity = {
            "student_id": student_id,
            "nickname": nickname,
            "role": role,
            "token": token or uuid.uuid4().hex,
            "client_ver": "classlive-1.2",
        }
        if code:
            self._identity["code"] = code
        ok = self.send(messages.make(messages.JOIN, self.room_id, **self._identity))
        if ok:
            self.start_heartbeat()
        return ok

    def send(self, msg: dict) -> bool:
        if not self.is_connected:
            return False
        try:
            data = framing.encode(msg)
        except ProtocolError as exc:
            log.warning("本地拒绝发送: %s", exc)
            return False
        with self._send_lock:
            sock = self._sock
            if sock is None:
                return False
            try:
                sock.sendall(data)
                return True
            except OSError as exc:
                log.warning("发送失败: %s", exc)
        self._handle_disconnect("send failed")
        return False

    def start_heartbeat(self) -> None:
        with self._lock:
            if self._heartbeat_thread is not None and self._heartbeat_thread.is_alive():
                return
            self._heartbeat_stop.clear()
            thread = threading.Thread(target=self._heartbeat_loop, name="net-heartbeat", daemon=True)
            self._heartbeat_thread = thread
        thread.start()

    def close(self) -> None:
        if self._closed.is_set():
            return
        self._closed.set()
        self._connected.clear()
        self._heartbeat_stop.set()
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass
        self._emit_state("closed")

    # ------------------------------------------------------------------ internals
    def _start_recv_thread(self, sock: socket.socket) -> None:
        thread = threading.Thread(target=self._recv_loop, args=(sock,), name="net-recv", daemon=True)
        self._recv_thread = thread
        thread.start()

    def _recv_loop(self, sock: socket.socket) -> None:
        buf = b""
        try:
            while not self._closed.is_set():
                try:
                    chunk = sock.recv(RECV_CHUNK)
                except OSError as exc:
                    log.info("接收中断: %s", exc)
                    break
                if not chunk:
                    break
                self._last_rx = time.monotonic()
                buf += chunk
                while True:
                    try:
                        msg, buf = framing.decode(buf)
                    except IncompleteFrame:
                        break
                    except ProtocolError as exc:
                        log.warning("协议错误，断开重连: %s", exc)
                        self._emit_state("protocol_error", str(exc))
                        self._handle_disconnect("protocol error")
                        return
                    try:
                        messages.validate(msg)
                    except ProtocolError as exc:
                        log.warning("丢弃非法服务端消息: %s", exc)
                        continue
                    if msg.get("type") == messages.WELCOME:
                        self._welcome_error = 0
                        if self._awaiting_welcome:
                            # 只有收到 WELCOME 才算「会话已重新认领」
                            self._awaiting_welcome = False
                            self._emit_state("reconnected", "会话已重新认领")
                        self._welcome_event.set()
                    elif (
                        msg.get("type") == messages.ERROR
                        and msg.get("code") == E_AUTH_FAILED
                        and self._awaiting_welcome
                    ):
                        # 重连时 token 已失效（保留期已过/被顶号）：交回重连线程统一上报
                        self._welcome_error = E_AUTH_FAILED
                        self._welcome_event.set()
                    for callback in list(self._message_callbacks):
                        try:
                            callback(msg)
                        except Exception:
                            log.exception("消息回调异常")
        finally:
            with self._lock:
                current = self._sock is sock
            if current and not self._closed.is_set():
                self._handle_disconnect("recv loop ended")

    def _heartbeat_loop(self) -> None:
        while not self._closed.is_set():
            if self._heartbeat_stop.wait(self.heartbeat_s):
                return
            if not self.is_connected:
                continue
            self.send(messages.make(messages.PING, self.room_id))
            # v1.23：读线程是阻塞 recv（settimeout(None)），对端掉线但没发 FIN 时会永远卡住，
            # 界面一直显示「已连接」。用「多久没收到任何字节」做活性判定，超时就主动断开重连。
            silent = time.monotonic() - self._last_rx
            # v1.24：服务端 30s 判 SUSPECT、60s 判 DEAD，但客户端此前只有在被断开后才知道。
            # 这里在「明显偏慢但还没死」时先给一次预警，UI 可提示用户别关页面/别掉线。
            suspect_after = max(self.heartbeat_s * 2, 15.0)
            if silent > suspect_after and not self._suspect_warned:
                self._suspect_warned = True
                log.warning("网络疑似不稳定：%.0fs 未收到服务端数据", silent)
                self._emit_state("suspect", f"网络不稳定：已 {int(silent)}s 未收到服务端响应")
            elif silent <= self.heartbeat_s and self._suspect_warned:
                self._suspect_warned = False
                self._emit_state("suspect_cleared", "网络已恢复")
            if silent > max(self.heartbeat_s * 3, 15):
                log.warning("心跳超时：%.0fs 未收到服务端数据，重建连接", silent)
                self._emit_state("reconnecting", "心跳超时，正在重连…")
                self._handle_disconnect("heartbeat timeout")
                return

    def _handle_disconnect(self, reason: str) -> None:
        start_reconnect = False
        with self._lock:
            if self._closed.is_set():
                return
            self._connected.clear()
            sock = self._sock
            self._sock = None
            if (
                self.auto_reconnect
                and self._identity is not None
                and not self._reconnecting
            ):
                self._reconnecting = True
                self._reconnect_thread = threading.Thread(
                    target=self._reconnect_loop, name="net-reconnect", daemon=True
                )
                start_reconnect = True
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        self._emit_state("disconnected", reason)

        if start_reconnect and self._reconnect_thread is not None:
            self._reconnect_thread.start()

    def _reconnect_loop(self) -> None:
        try:
            for attempt in range(1, RECONNECT_ATTEMPTS + 1):
                if self._closed.is_set():
                    return
                # full jitter：delay ~ U(min, min(cap, base * 2^(n-1)))
                ceiling = min(RECONNECT_CAP_S, RECONNECT_BASE_S * (2 ** (attempt - 1)))
                delay = random.uniform(RECONNECT_MIN_S, ceiling)
                self._emit_state(
                    "reconnecting", f"第 {attempt}/{RECONNECT_ATTEMPTS} 次，{delay:.2f}s 后重试"
                )
                if self._heartbeat_stop.wait(delay):
                    return
                if self.connect():
                    break
            else:
                self._emit_state("reconnect_failed", f"{RECONNECT_ATTEMPTS} 次重连均失败")
                return

            if self._identity is None:
                return
            self._welcome_event.clear()
            self._welcome_error = 0
            self._awaiting_welcome = True
            self.send(messages.make(messages.JOIN, self.room_id, **self._identity))
            # 不在这里发 RESYNC：各客户端收到 WELCOME 后会发一次（可带本地 pending 的 qid）。
            # 否则同一轮重连会触发两轮 RESYNC/RESYNC_STATE，造成冗余 SUBMIT 与 attempts 多计。
            self.start_heartbeat()
            # G2：等 WELCOME 再算成功；JOIN 被拒/超时必须报 reconnect_failed，不能给假阳性。
            got_welcome = self._welcome_event.wait(timeout=5.0)
            self._awaiting_welcome = False
            if got_welcome and not self._welcome_error:
                # reconnected 已由接收线程在 WELCOME 到达时上报，避免重复
                return
            if self._welcome_error:
                self._emit_state(
                    "reconnect_failed", f"会话认领失败（错误码 {self._welcome_error}）"
                )
            else:
                self._emit_state("reconnect_failed", "JOIN 后 5 秒未收到 WELCOME")
            self._close_socket_quietly()
        finally:
            with self._lock:
                self._reconnecting = False

    def _close_socket_quietly(self) -> None:
        """认领失败后关掉 TCP，但不触发又一轮自动重连/「断线中」状态。"""
        with self._lock:
            self._connected.clear()
            sock, self._sock = self._sock, None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def _emit_state(self, event: str, detail: str = "") -> None:
        for callback in list(self._state_callbacks):
            try:
                callback(event, detail)
            except Exception:
                log.exception("状态回调异常")
