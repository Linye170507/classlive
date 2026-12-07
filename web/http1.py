"""手写 HTTP/1.1 子集（P1-3，替换 `http.server`，不依赖标准库的 HTTP 实现）。

支持浏览器桥实际需要的部分：
- 请求行 + 头部解析（大小写不敏感），最大头部 16 KB；
- `Content-Length` 与 `Transfer-Encoding: chunked` 请求体；
- `Connection: keep-alive / close`（HTTP/1.1 默认长连接），空闲超时 15s；
- 与 `BaseHTTPRequestHandler` 对齐的最小响应 API：`send_response / send_header /
  end_headers / wfile.write`，从而 `Bridge.handle_http` 无需改写业务逻辑；
- WebSocket 升级：业务层直接接管 `request.connection`（`request.hijacked = True`），
  本模块不再写任何字节。

不实现：HTTP/2、分块响应（由 Content-Length 覆盖）、压缩、multipart。
"""

from __future__ import annotations

import io
import logging
import socket
import threading

log = logging.getLogger("classlive.http1")

MAX_HEAD_BYTES = 16 * 1024
MAX_BODY_BYTES = 1024 * 1024
# chunked 尾部 trailer 的累计上限（正常浏览器不会发 trailer）
MAX_TRAILER_BYTES = 8 * 1024
IDLE_TIMEOUT_S = 15.0
READ_CHUNK = 8192

REASONS = {
    100: "Continue",
    101: "Switching Protocols",
    200: "OK",
    400: "Bad Request",
    403: "Forbidden",
    404: "Not Found",
    405: "Method Not Allowed",
    413: "Payload Too Large",
    431: "Request Header Fields Too Large",
    500: "Internal Server Error",
    503: "Service Unavailable",
}


class HeaderDict:
    """大小写不敏感的头部字典；键在内部统一小写。"""

    def __init__(self, items: list[tuple[str, str]] | None = None):
        self._items: dict[str, str] = {}
        for key, value in items or []:
            self._items[key.lower()] = value

    def get(self, key: str, default=None):
        return self._items.get(key.lower(), default)

    def __contains__(self, key: str) -> bool:
        return key.lower() in self._items

    def items(self):
        return self._items.items()

    def __len__(self) -> int:
        return len(self._items)


class ResponseWriter:
    def __init__(self, request: "Request"):
        self.request = request

    def write(self, data: bytes) -> None:
        if not data:
            return
        try:
            self.request.connection.sendall(data)
        except OSError:
            self.request.close_connection = True


class Request:
    """一条已解析的请求；API 与 `BaseHTTPRequestHandler` 的最小交集保持一致。"""

    def __init__(self, sock: socket.socket, command: str, path: str, version: str, headers: HeaderDict, body: bytes):
        self.connection = sock
        self.command = command
        self.path = path
        self.request_version = version
        self.headers = headers
        self.rfile = io.BytesIO(body)
        self.wfile = ResponseWriter(self)
        conn_header = (headers.get("connection") or "").lower()
        if version == "HTTP/1.0":
            self.close_connection = "keep-alive" not in conn_header
        else:
            self.close_connection = "close" in conn_header
        self.hijacked = False
        self._status: int | None = None
        self._response_headers: list[tuple[str, str]] = []
        self._ended = False

    # ------------------------------------------------------------------ response API
    def send_response(self, code: int) -> None:
        self._status = int(code)

    def send_header(self, key: str, value: str) -> None:
        self._response_headers.append((str(key), str(value)))

    def end_headers(self) -> None:
        if self._ended:
            return
        self._ended = True
        code = self._status or 500
        reason = REASONS.get(code, "OK")
        names = {key.lower() for key, _ in self._response_headers}
        if "connection" not in names:
            self._response_headers.append(
                ("Connection", "close" if self.close_connection else "keep-alive")
            )
        lines = [f"HTTP/1.1 {code} {reason}"]
        lines += [f"{key}: {value}" for key, value in self._response_headers]
        raw = ("\r\n".join(lines) + "\r\n\r\n").encode("iso-8859-1", "replace")
        try:
            self.connection.sendall(raw)
        except OSError:
            self.close_connection = True


class HTTPError(Exception):
    def __init__(self, status: int, message: str = ""):
        super().__init__(message or str(status))
        self.status = status
        self.message = message


def _recv_more(sock: socket.socket, buf: bytes, want: int) -> bytes:
    while len(buf) < want:
        chunk = sock.recv(READ_CHUNK)
        if not chunk:
            raise ConnectionError("对端关闭")
        buf += chunk
    return buf


def _read_chunked(sock: socket.socket, buf: bytes) -> tuple[bytes, bytes]:
    out = bytearray()
    while True:
        if b"\r\n" not in buf:
            buf = _recv_more(sock, buf, len(buf) + 1)
            continue
        line, _, buf = buf.partition(b"\r\n")
        try:
            size = int(line.split(b";", 1)[0].strip() or b"0", 16)
        except ValueError as exc:
            raise HTTPError(400, "非法 chunk 长度") from exc
        if size == 0:
            # 尾部 trailer：一直读到空行（v1.23：累计上限，防止对端不发空行把线程拖死）
            trailer_bytes = 0
            while True:
                if b"\r\n" in buf:
                    trailer, _, buf = buf.partition(b"\r\n")
                    if not trailer:
                        return bytes(out), buf
                    trailer_bytes += len(trailer) + 2
                    if trailer_bytes > MAX_TRAILER_BYTES:
                        raise HTTPError(400, "trailer 过大")
                else:
                    buf = _recv_more(sock, buf, len(buf) + 1)
                    if len(buf) > MAX_TRAILER_BYTES:
                        raise HTTPError(400, "trailer 过大")
        if len(out) + size > MAX_BODY_BYTES:
            raise HTTPError(413, "请求体过大")
        buf = _recv_more(sock, buf, size + 2)
        out += buf[:size]
        buf = buf[size + 2 :]


def read_request(sock: socket.socket, buf: bytes) -> tuple[Request | None, bytes]:
    """从字节流里读一条完整请求；返回 (req, 剩余字节)。EOF 返回 (None, b"")。"""
    while b"\r\n\r\n" not in buf:
        if len(buf) > MAX_HEAD_BYTES:
            raise HTTPError(431, "请求头过大")
        chunk = sock.recv(READ_CHUNK)
        if not chunk:
            return None, b""
        buf += chunk
    head, _, buf = buf.partition(b"\r\n\r\n")
    if len(head) > MAX_HEAD_BYTES:
        raise HTTPError(431, "请求头过大")
    try:
        text = head.decode("iso-8859-1")
    except UnicodeDecodeError as exc:
        raise HTTPError(400, "请求头编码非法") from exc
    lines = text.split("\r\n")
    parts = lines[0].split(" ")
    if len(parts) != 3:
        raise HTTPError(400, "请求行格式错误")
    command, path, version = parts
    if version not in ("HTTP/1.0", "HTTP/1.1"):
        raise HTTPError(400, "不支持的 HTTP 版本")
    headers = HeaderDict()
    for line in lines[1:]:
        if not line:
            continue
        key, sep, value = line.partition(":")
        if not sep:
            raise HTTPError(400, "请求头缺少冒号")
        headers._items[key.strip().lower()] = value.strip()

    transfer = (headers.get("transfer-encoding") or "").lower()
    if transfer and headers.get("content-length") is not None:
        # v1.23：同时带 CL 与 TE 是典型的请求走私载荷，两种长度解读不一致，直接拒绝
        raise HTTPError(400, "不能同时使用 Content-Length 与 Transfer-Encoding")
    if "chunked" in transfer:
        body, buf = _read_chunked(sock, buf)
    else:
        try:
            length = int(headers.get("content-length") or "0")
        except ValueError as exc:
            raise HTTPError(400, "Content-Length 非法") from exc
        if length < 0 or length > MAX_BODY_BYTES:
            raise HTTPError(413, "请求体过大")
        buf = _recv_more(sock, buf, length) if length else buf
        body, buf = buf[:length], buf[length:]
    return Request(sock, command, path, version, headers, body), buf


class HTTPServer:
    """每连接一线程的 HTTP/1.1 长连接服务器；接口与 `ThreadingHTTPServer` 对齐。"""

    def __init__(self, host: str, port: int, handler, *, idle_timeout: float = IDLE_TIMEOUT_S, backlog: int = 128):
        self.host = host
        self.port = int(port)
        self.handler = handler
        self.idle_timeout = idle_timeout
        self.backlog = backlog
        self._sock: socket.socket | None = None
        self._stop = threading.Event()
        self._threads: set[threading.Thread] = set()
        self._conns: set[socket.socket] = set()
        self._lock = threading.Lock()
        self.server_address = (host, self.port)

    def bind(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.listen(self.backlog)
        sock.settimeout(0.5)
        self._sock = sock
        self.port = int(sock.getsockname()[1])
        self.server_address = (self.host, self.port)

    def serve_forever(self) -> None:
        if self._sock is None:
            self.bind()
        log.info("HTTP/1.1 (hand-written) listening on %s:%s", self.host, self.port)
        while not self._stop.is_set():
            try:
                conn, addr = self._sock.accept()  # type: ignore[union-attr]
            except socket.timeout:
                continue
            except OSError:
                break
            thread = threading.Thread(target=self._serve_conn, args=(conn, addr), daemon=True)
            with self._lock:
                self._threads.add(thread)
                self._conns.add(conn)
            thread.start()

    def _serve_conn(self, conn: socket.socket, addr: tuple) -> None:
        try:
            try:
                conn.settimeout(self.idle_timeout)
            except OSError:
                # v1.25：页面关闭竞态下 shutdown() 可能已关闭该 socket，
                # Windows 会抛 WinError 10038（对非套接字操作），不能让它冒成线程异常。
                return
            buf = b""
            while not self._stop.is_set():
                try:
                    request, buf = read_request(conn, buf)
                except HTTPError as exc:
                    self._send_error(conn, exc.status)
                    break
                except (ConnectionError, OSError, socket.timeout):
                    break
                if request is None:
                    break
                try:
                    self.handler(request)
                except Exception:
                    log.exception("HTTP 处理异常 %s", addr)
                    if not request.hijacked:
                        self._send_error(conn, 500)
                    break
                if request.hijacked or request.close_connection:
                    break
                if not request._ended and not request.hijacked:
                    # 业务没写响应（不应该发生），补一个 500 防止客户端挂死。
                    self._send_error(conn, 500)
                    break
        finally:
            with self._lock:
                self._threads.discard(threading.current_thread())
                self._conns.discard(conn)
            try:
                conn.close()
            except OSError:
                pass

    @staticmethod
    def _send_error(conn: socket.socket, code: int) -> None:
        body = f"{code} {REASONS.get(code, 'Error')}".encode("utf-8")
        head = (
            f"HTTP/1.1 {code} {REASONS.get(code, 'Error')}\r\n"
            "Content-Type: text/plain; charset=utf-8\r\n"
            f"Content-Length: {len(body)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("iso-8859-1")
        try:
            conn.sendall(head + body)
        except OSError:
            pass

    def shutdown(self) -> None:
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        # keep-alive 连接会阻塞在 recv 上，必须主动关掉，否则 join 要等到空闲超时。
        with self._lock:
            conns = list(self._conns)
        for conn in conns:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                conn.close()
            except OSError:
                pass
        with self._lock:
            threads = list(self._threads)
        for thread in threads:
            thread.join(timeout=1.0)

    def server_close(self) -> None:
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
