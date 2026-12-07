"""单连接封装：非阻塞收发 + 有界发送缓冲 + select 读写就绪轮询。

P0-1 改造要点（对照旧版「阻塞 sendall + 无上限」）：
- socket 全程非阻塞：收方向用 `select` 等可读，发方向只在有积压时等可写；
- 每次 `send()` 先尝试直接写，写不完（EAGAIN）才进入本连接的有界队列；
- 队列上限 `MAX_OUT_BYTES`：溢出时优先丢最旧的 `STATS`（教师端展示类消息），
  仍放不下则判定为慢客户端并主动断开——广播线程永远不会被某个慢 socket 卡住；
- 保留 JOIN 前的预认证超时，防止只连不认证的连接长期占用线程与句柄。

所有 `send` 由 `_send_lock` 串行化，可从任意线程调用；队列只能由本连接的
`recv_loop` 线程在 select 可写时冲刷，因此同一连接的字节顺序始终不会乱。
"""

from __future__ import annotations

import collections
import logging
import select
import socket
import threading
import time

from protocol import framing, messages
from protocol.errors import ERROR_TEXT, ProtocolError

log = logging.getLogger("classlive.conn")

RECV_CHUNK = 8192
# 预认证连接必须在此时限内完成 JOIN；超时由接收循环主动回收。
PREAUTH_TIMEOUT_S = 30.0
# select 的轮询粒度：既用于预认证超时判定，也决定「积压数据」的最坏冲刷延迟。
SELECT_TIMEOUT_S = 0.5
# 单连接发送缓冲上限（字节）。正常课堂消息远小于此值，只有慢/死客户端会触发。
MAX_OUT_BYTES = 256 * 1024
# 协议错误回包使用的一次性阻塞发送上限，避免对端不读时无限等待。
SEND_TIMEOUT_S = 2.0

# P0-4 单连接令牌桶：全局 30 条突发 / 20 条每秒；SUBMIT 单桶 20 条突发，
# 保证「一次批量作答（≤20 题）」不会被误判成刷屏。
RATE_BURST = 30.0
RATE_PER_SEC = 20.0
SUBMIT_BURST = 20.0
# v1.23 聊天单独一个更小的桶：避免刷频道把 SUBMIT / PING 的令牌一起挤掉，
# 表现为「聊天时答题提交失败 / 心跳超时」。
CHAT_BURST = 5.0
CHAT_PER_SEC = 2.0

_DROP_STATS_TYPES = frozenset({messages.STATS})


class Connection:
    """一条 TCP 连接的非阻塞收发封装；所有 send 可跨线程调用且不会阻塞调用者。"""

    def __init__(self, sock: socket.socket, addr: tuple, room_id: str):
        self.sock = sock
        self.addr = addr
        self.room_id = room_id
        self._send_lock = threading.Lock()
        self._out: collections.deque[tuple[bytes, str]] = collections.deque()
        self._out_bytes = 0
        self._closed = False
        self.dropped_stats = 0
        self._rate_lock = threading.Lock()
        self._buckets: dict[str, tuple[float, float]] = {}
        self.created_at = time.monotonic()
        # v1.18：大厅订阅连接（未 JOIN，只拉房间列表）。这类连接不适用预认证超时，
        # 否则「未加入课堂」的学生端每 30s 就会被回收、房间列表推不出去。
        self.lobby = False
        self.last_recv_at = time.monotonic()
        self.session_id: str | None = None
        self.student_id: str | None = None
        self.role: str | None = None
        try:
            # 交互式小消息禁用 Nagle，避免「小包等待 ACK」叠加出额外 RTT。
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        try:
            sock.setblocking(False)
        except OSError:
            pass

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def pending_bytes(self) -> int:
        """当前尚未写出的字节数（观测用，不加锁读取是近似值）。"""
        return self._out_bytes

    # ------------------------------------------------------------------ rate limit
    def allow_message(self, msg_type: str) -> bool:
        """P0-4 令牌桶：先扣全局桶，SUBMIT/CHAT 再扣各自专属桶；超限返回 False。"""
        now = time.monotonic()
        with self._rate_lock:
            if not self._take_locked("", RATE_BURST, now):
                return False
            if msg_type == messages.SUBMIT:
                return self._take_locked("SUBMIT", SUBMIT_BURST, now)
            if msg_type == messages.CHAT_SEND:
                return self._take_locked("CHAT", CHAT_BURST, now, rate=CHAT_PER_SEC)
            return True

    def _take_locked(
        self, key: str, capacity: float, now: float, *, rate: float = RATE_PER_SEC
    ) -> bool:
        tokens, stamp = self._buckets.get(key, (capacity, now))
        if stamp < now:
            tokens = min(capacity, tokens + (now - stamp) * rate)
        if tokens < 1.0:
            self._buckets[key] = (tokens, now)
            return False
        self._buckets[key] = (tokens - 1.0, now)
        return True

    # ------------------------------------------------------------------ send
    def send(self, msg: dict) -> bool:
        """编码并投递一条消息；永不阻塞调用线程。返回 False 表示连接不可用或已溢出。"""
        if self._closed:
            return False
        try:
            data = framing.encode(msg)
        except ProtocolError as exc:
            log.warning("拒绝发送非法消息 addr=%s: %s", self.addr, exc)
            return False
        return self._enqueue(data, str(msg.get("type") or ""))

    def _enqueue(self, data: bytes, msg_type: str) -> bool:
        with self._send_lock:
            if self._closed:
                return False
            if not self._out:
                try:
                    sent = self.sock.send(data)
                except (BlockingIOError, InterruptedError):
                    sent = 0
                except OSError as exc:
                    log.info("发送失败 addr=%s: %s", self.addr, exc)
                    self._close_locked()
                    return False
                if sent == len(data):
                    return True
                self._out.append((memoryview(data)[sent:].tobytes(), msg_type))
                self._out_bytes += len(data) - sent
                return True

            if self._out_bytes + len(data) > MAX_OUT_BYTES:
                self._drop_stats_locked()
            if self._out_bytes + len(data) > MAX_OUT_BYTES:
                log.warning(
                    "慢客户端断开 addr=%s：积压 %d 字节超过上限 %d",
                    self.addr,
                    self._out_bytes,
                    MAX_OUT_BYTES,
                )
                self._close_locked()
                return False
            self._out.append((data, msg_type))
            self._out_bytes += len(data)
            return True

    def _drop_stats_locked(self) -> None:
        """丢最旧的一条 STATS（没有就丢队首），给关键消息腾出空间。"""
        find_index = None
        for index, (_, msg_type) in enumerate(self._out):
            if msg_type in _DROP_STATS_TYPES:
                find_index = index
                break
        if find_index is None:
            find_index = 0
        chunk, _ = self._out[find_index]
        del self._out[find_index]
        self._out_bytes -= len(chunk)
        if chunk:
            self.dropped_stats += 1

    def _flush_locked(self) -> bool:
        """在 select 报告可写后尽量把积压写完；返回 False 表示连接已失效。"""
        while self._out:
            chunk, msg_type = self._out[0]
            try:
                sent = self.sock.send(chunk)
            except (BlockingIOError, InterruptedError):
                return True
            except OSError as exc:
                log.info("发送失败 addr=%s: %s", self.addr, exc)
                self._close_locked()
                return False
            if sent < len(chunk):
                self._out[0] = (chunk[sent:], msg_type)
                self._out_bytes -= sent
                return True
            self._out.popleft()
            self._out_bytes -= len(chunk)
        return True

    # ------------------------------------------------------------------ recv
    def recv_loop(self, on_msg) -> None:
        """非阻塞收帧循环：每轮 select 同时处理「可读」与「可写（有积压）」。

        JOIN 之前持续检查预认证期限；JOIN 之后由心跳扫描负责回收失联会话。
        """
        buf = b""
        while not self._closed:
            if (
                self.student_id is None
                and not self.lobby
                and time.monotonic() - self.created_at >= PREAUTH_TIMEOUT_S
            ):
                log.info(
                    "预认证超时 addr=%s: %.0fs 内未完成 JOIN，回收连接",
                    self.addr,
                    PREAUTH_TIMEOUT_S,
                )
                self.close()
                break

            want_write = bool(self._out_bytes)
            try:
                readable, writable, _ = select.select(
                    [self.sock], [self.sock] if want_write else [], [], SELECT_TIMEOUT_S
                )
            except (OSError, ValueError):
                break

            if writable:
                with self._send_lock:
                    if not self._flush_locked():
                        break
            if not readable:
                continue

            try:
                chunk = self.sock.recv(RECV_CHUNK)
            except (BlockingIOError, InterruptedError):
                continue
            except OSError as exc:
                log.info("接收中断 addr=%s: %s", self.addr, exc)
                break
            if not chunk:
                log.info("对端关闭连接 addr=%s", self.addr)
                break

            self.last_recv_at = time.monotonic()
            buf += chunk

            while not self._closed:
                try:
                    msg, buf = framing.decode(buf)
                except framing.IncompleteFrame:
                    break
                except ProtocolError as exc:
                    log.warning("协议错误 addr=%s: %s", self.addr, exc)
                    self._send_protocol_error(exc)
                    self.close()
                    return
                try:
                    on_msg(msg, self)
                except Exception:  # 业务异常不得拖垮收帧线程
                    log.exception("消息处理异常 addr=%s", self.addr)

    def _send_protocol_error(self, exc: ProtocolError) -> None:
        error = messages.make_error(
            exc.code,
            exc.msg or ERROR_TEXT.get(exc.code, "协议错误"),
            self.room_id,
            exc.ref_msg_id or "",
        )
        try:
            data = framing.encode(error)
        except ProtocolError:
            return
        with self._send_lock:
            if self._closed:
                return
            # 错误帧必须尽力送达：临时切到带超时的阻塞模式，写完立即恢复非阻塞。
            try:
                self.sock.settimeout(SEND_TIMEOUT_S)
                self.sock.sendall(data)
            except OSError:
                pass
            finally:
                try:
                    self.sock.setblocking(False)
                except OSError:
                    pass

    # ------------------------------------------------------------------ close
    def close(self) -> None:
        with self._send_lock:
            self._close_locked()

    def _close_locked(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._out.clear()
        self._out_bytes = 0
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass
