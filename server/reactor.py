"""selectors 单线程 reactor 版服务端（P1-1 对照实验用）。

设计要点：
- **复用** `ClassLiveServer` 的全部业务逻辑（房间、会话、计票、SQLite、定时器），
  本模块只替换 I/O 层：把所有连接的读/写/接入放进一个事件循环；
- 连接对象实现 `send / close`，二者只做「入队 + 唤醒」，真正的 `send` 由事件循环完成；
- 用 `socket.socketpair()` 做唤醒：业务线程（定时器、心跳、数据库）入队后立即打断
  `select`，不必等超时轮询；
- 连接数从「每连接一线程」降为「一个 reactor 线程 + 少量后台线程」，用于和
  `server.main` 的线程模型做同机对照压测。

这不是生产默认实现：SQLite 单写线程、心跳扫描仍是独立线程，只是把网络 I/O
集中到一个 selector 上。启动：
    python -m server.reactor --config config.json
"""

from __future__ import annotations

import argparse
import collections
import json
import logging
import selectors
import socket
import threading
import time

from protocol import framing
from protocol.errors import E_FRAME_TOO_LARGE, ERROR_TEXT, ProtocolError

from .connection import (
    CHAT_BURST,
    CHAT_PER_SEC,
    MAX_OUT_BYTES,
    PREAUTH_TIMEOUT_S,
    RATE_BURST,
    RATE_PER_SEC,
    SUBMIT_BURST,
)
from .main import DEFAULT_CONFIG, ClassLiveServer, load_config
from protocol import messages

log = logging.getLogger("classlive.reactor")

ACCEPT_POLL_S = 0.5


class ReactorConn:
    """reactor 连接：与 `server.connection.Connection` 保持同名的 send/close 接口。"""

    def __init__(self, sock: socket.socket, addr: tuple, room_id: str, server: "ReactorServer"):
        self.sock = sock
        self.addr = addr
        self.room_id = room_id
        self._server = server
        self.fd = sock.fileno()
        self.registered_events = selectors.EVENT_READ
        self.student_id: str | None = None
        self.session_id: str | None = None
        self.role: str | None = None
        self.created_at = time.monotonic()
        self.closed = False
        self.inbuf = b""
        self.out: collections.deque[bytes] = collections.deque()
        self.out_bytes = 0
        # v1.23：与线程版 Connection 对齐——大厅连接不适用预认证超时，且必须有令牌桶。
        # 缺 allow_message 时 core._on_message 的 getattr 兜底会静默跳过全部限流。
        self.lobby = False
        self._buckets: dict[str, tuple[float, float]] = {}
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass

    # ------------------------------------------------------------------ rate limit
    def allow_message(self, msg_type: str) -> bool:
        """与线程版 Connection 一致的令牌桶（全局桶 + SUBMIT/CHAT 专属桶）。"""
        now = time.monotonic()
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

    def send(self, msg: dict) -> bool:
        if self.closed:
            return False
        try:
            data = framing.encode(msg)
        except ProtocolError as exc:
            log.warning("拒绝发送非法消息 addr=%s: %s", self.addr, exc)
            return False
        if self.out_bytes + len(data) > MAX_OUT_BYTES:
            # 慢客户端：直接断开，避免无界内存增长。
            self.close()
            return False
        self.out.append(data)
        self.out_bytes += len(data)
        self._server.wake()
        return True

    def send_error(self, exc: ProtocolError) -> None:
        error = messages.make_error(
            exc.code,
            exc.msg or ERROR_TEXT.get(exc.code, "协议错误"),
            self.room_id,
            exc.ref_msg_id or "",
        )
        try:
            # 事件循环里的 socket 是非阻塞的，错误帧用一次短超时阻塞发送，尽力送达。
            self.sock.settimeout(1.0)
            self.sock.sendall(framing.encode(error))
        except OSError:
            pass
        finally:
            try:
                self.sock.setblocking(False)
            except OSError:
                pass

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            self.sock.close()
        except OSError:
            pass


class ReactorServer:
    def __init__(self, core: ClassLiveServer):
        self.core = core
        self.room_id = core.room_id
        self._running = False
        self._selector = selectors.DefaultSelector()
        self._listen: socket.socket | None = None
        self._wake_r: socket.socket | None = None
        self._wake_w: socket.socket | None = None
        self._conns: dict[int, ReactorConn] = {}
        self._thread: threading.Thread | None = None
        self._threads: list[threading.Thread] = []

    # ------------------------------------------------------------------ life cycle
    def bind(self) -> int:
        core = self.core
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((core.host, core.port))
        sock.listen(core.backlog)
        sock.setblocking(False)
        self._listen = sock
        self.core.port = int(sock.getsockname()[1])
        self._selector.register(sock, selectors.EVENT_READ, "accept")

        wake_r, wake_w = socket.socketpair()
        wake_r.setblocking(False)
        wake_w.setblocking(False)
        self._wake_r, self._wake_w = wake_r, wake_w
        self._selector.register(wake_r, selectors.EVENT_READ, "wake")
        return self.core.port

    def start_background(self) -> threading.Thread:
        self.start_services()
        self._thread = threading.Thread(target=self.run_forever, name="reactor-loop", daemon=True)
        self._thread.start()
        return self._thread

    def start_services(self) -> None:
        """启动与线程版共用的后台服务：定时收卷、心跳扫描、STATS 合并。"""
        if self._listen is None:
            self.bind()
        core = self.core
        core._running = True
        core.timer.start()
        core._stats_stop.clear()
        stats_thread = threading.Thread(
            target=core._stats_flush_loop, name="stats-coalescer", daemon=True
        )
        stats_thread.start()
        heartbeat = threading.Thread(target=core._heartbeat_loop, name="heartbeat-monitor", daemon=True)
        heartbeat.start()
        self._threads = [stats_thread, heartbeat]

    def run_forever(self) -> None:
        if self._listen is None:
            self.start_services()
        self._running = True
        log.info("Reactor listening on %s (单线程 selectors)", self.core.port)
        while self._running:
            events = self._selector.select(ACCEPT_POLL_S)
            for key, mask in events:
                tag = key.data
                if tag == "accept":
                    self._accept_all()
                elif tag == "wake":
                    self._drain_wake()
                else:
                    self._handle_conn(tag, mask)
            self._scan_preauth()
            self._sync_interests()

    def stop(self) -> None:
        self._running = False
        self.wake()
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=2.0)
        for conn in list(self._conns.values()):
            conn.close()
        self._conns.clear()
        try:
            self._selector.close()
        except OSError:
            pass
        for sock in (self._listen, self._wake_r, self._wake_w):
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
        self._listen = self._wake_r = self._wake_w = None
        self.core.shutdown()

    # ------------------------------------------------------------------ selector
    def wake(self) -> None:
        if self._wake_w is None:
            return
        try:
            self._wake_w.send(b"\x01")
        except OSError:
            pass

    def _drain_wake(self) -> None:
        if self._wake_r is None:
            return
        try:
            while True:
                if not self._wake_r.recv(4096):
                    break
        except (BlockingIOError, InterruptedError):
            pass
        except OSError:
            pass

    def _accept_all(self) -> None:
        core = self.core
        while True:
            try:
                client_sock, addr = self._listen.accept()  # type: ignore[union-attr]
            except (BlockingIOError, InterruptedError):
                return
            except OSError:
                return
            client_sock.setblocking(False)
            pending = sum(1 for c in self._conns.values() if c.student_id is None)
            if len(self._conns) >= core.max_connections or pending >= core.max_pending_auth:
                log.warning("Reactor 拒绝连接 addr=%s：超出连接/预认证上限", addr)
                try:
                    client_sock.close()
                except OSError:
                    pass
                continue
            conn = ReactorConn(client_sock, addr, self.room_id, self)
            self._conns[conn.fd] = conn
            self._selector.register(client_sock, selectors.EVENT_READ, conn)

    def _sync_interests(self) -> None:
        """只在「有无待写数据」发生翻转时 modify，避免每轮 O(N) 次系统调用。"""
        for conn in list(self._conns.values()):
            if conn.closed:
                continue
            want = selectors.EVENT_READ | (selectors.EVENT_WRITE if conn.out else 0)
            if want == conn.registered_events:
                continue
            try:
                self._selector.modify(conn.sock, want, conn)
                conn.registered_events = want
            except (KeyError, ValueError, OSError):
                pass

    def _handle_conn(self, conn: ReactorConn, mask: int) -> None:
        if conn.closed:
            self._drop(conn)
            return
        if mask & selectors.EVENT_WRITE:
            if not self._flush(conn):
                self._drop(conn)
                return
        if mask & selectors.EVENT_READ:
            if not self._read(conn):
                self._drop(conn)

    def _flush(self, conn: ReactorConn) -> bool:
        while conn.out:
            data = conn.out[0]
            try:
                sent = conn.sock.send(data)
            except (BlockingIOError, InterruptedError):
                return True
            except OSError:
                return False
            if sent < len(data):
                conn.out[0] = data[sent:]
                conn.out_bytes -= sent
                return True
            conn.out.popleft()
            conn.out_bytes -= len(data)
        return True

    def _read(self, conn: ReactorConn) -> bool:
        try:
            chunk = conn.sock.recv(8192)
        except (BlockingIOError, InterruptedError):
            return True
        except OSError:
            return False
        if not chunk:
            return False
        conn.inbuf += chunk
        while True:
            try:
                msg, conn.inbuf = framing.decode(conn.inbuf)
            except framing.IncompleteFrame:
                return True
            except ProtocolError as exc:
                log.warning("协议错误 addr=%s: %s", conn.addr, exc)
                conn.send_error(exc)
                if exc.code == E_FRAME_TOO_LARGE:
                    conn.inbuf = b""
                return False
            try:
                self.core._on_message(msg, conn)  # noqa: SLF001 - 复用同一套业务路由
            except Exception:
                log.exception("Reactor 消息处理异常 addr=%s", conn.addr)

    def _scan_preauth(self) -> None:
        now = time.monotonic()
        for conn in list(self._conns.values()):
            # 大厅订阅连接（未 JOIN，只拉房间列表）不能被预认证超时回收，
            # 否则房间列表推送会周期性断掉（线程版 Connection 早已同样处理）。
            if conn.lobby:
                continue
            if conn.student_id is None and now - conn.created_at >= PREAUTH_TIMEOUT_S:
                log.info("Reactor 预认证超时 addr=%s", conn.addr)
                self._drop(conn)

    def _drop(self, conn: ReactorConn) -> None:
        self._conns.pop(conn.fd, None)
        try:
            self._selector.unregister(conn.sock)
        except (KeyError, ValueError, OSError):
            pass
        session = self.core.registry.remove_conn(conn)
        conn.close()
        if session is not None:
            log.info("Reactor LEAVE student_id=%s", session.student_id)
            self.core._broadcast_stats()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ClassLive reactor 对照服务端")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG))
    parser.add_argument("--insecure", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    config = load_config(args.config)
    core = ClassLiveServer(config, allow_insecure_teacher=args.insecure)
    server = ReactorServer(core)
    server.start_services()
    try:
        server.run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
