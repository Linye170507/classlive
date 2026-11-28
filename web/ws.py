"""RFC6455 WebSocket 最小子集（无第三方依赖）。

只实现浏览器学生端需要的部分：
- 握手：`Sec-WebSocket-Accept = base64(sha1(key + GUID))`，版本必须 13；
- 帧：`0x1` text / `0x8` close / `0x9` ping（自动回 `0xA` pong）；
- 客户端帧必带掩码（解掩码），服务端帧不掩码；
- payload 长度支持 7 位 / 16 位；单帧上限 4 KB（协议上限 64 KB，浏览器侧更严）。

不做：分片帧（continuation）、64 位长度、扩展协议（permessage-deflate）。
"""

from __future__ import annotations

import base64
import hashlib
import json
import socket

from protocol.errors import IncompleteFrame

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

OP_CONT = 0x0
OP_TEXT = 0x1
OP_BINARY = 0x2
OP_CLOSE = 0x8
OP_PING = 0x9
OP_PONG = 0xA

MAX_FRAME = 4096
# 一次 recv 里最多连续处理多少个控制帧（PING/PONG），防止对端用控制帧洪泛拖住线程
MAX_CONTROL_FRAMES = 64
WRITE_TIMEOUT_S = 0.2


class WSHandshakeError(Exception):
    """握手失败：`status` 用于 HTTP 响应码（400/403）。"""

    def __init__(self, status: int, reason: str):
        super().__init__(reason)
        self.status = status
        self.reason = reason


class WSProtocolError(Exception):
    """帧层错误：桥应回 close 帧并断开。"""

    def __init__(self, reason: str, code: int = 1002):
        super().__init__(reason)
        self.reason = reason
        self.code = code


class WSClosed(Exception):
    """对端发送了 close 帧。"""


def compute_accept(key: str) -> str:
    digest = hashlib.sha1((key + GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def parse_handshake(headers: dict[str, str]) -> str:
    """校验握手头并返回 `Sec-WebSocket-Key`；失败抛 WSHandshakeError。"""
    upgrade = headers.get("upgrade", "").lower()
    connection = headers.get("connection", "").lower()
    version = headers.get("sec-websocket-version", "")
    key = headers.get("sec-websocket-key", "")
    if upgrade != "websocket":
        raise WSHandshakeError(400, "缺少 Upgrade: websocket")
    if "upgrade" not in connection:
        raise WSHandshakeError(400, "Connection 必须包含 Upgrade")
    if version != "13":
        raise WSHandshakeError(400, "Sec-WebSocket-Version 必须为 13")
    if not key:
        raise WSHandshakeError(400, "缺少 Sec-WebSocket-Key")
    try:
        raw = base64.b64decode(key.encode("ascii"), validate=True)
    except Exception as exc:  # noqa: BLE001 - 任何非法 base64 都算坏请求
        raise WSHandshakeError(400, "Sec-WebSocket-Key 不是合法 base64") from exc
    if len(raw) != 16:
        raise WSHandshakeError(400, "Sec-WebSocket-Key 必须是 16 字节")
    return key


def build_response(key: str) -> bytes:
    return (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {compute_accept(key)}\r\n"
        "\r\n"
    ).encode("ascii")


def encode_frame(payload: bytes, opcode: int = OP_TEXT) -> bytes:
    """编服务端帧（不掩码）。"""
    length = len(payload)
    head = bytes([0x80 | opcode])
    if length < 126:
        head += bytes([length])
    elif length < 65536:
        head += bytes([126]) + length.to_bytes(2, "big")
    else:
        head += bytes([127]) + length.to_bytes(8, "big")
    return head + payload


def decode_frame(buffer: bytes, max_frame: int = MAX_FRAME) -> tuple[int, bytes, bytes]:
    """解一帧；数据不足抛 `IncompleteFrame`，非法帧抛 `WSProtocolError`。"""
    if len(buffer) < 2:
        raise IncompleteFrame("帧头不足 2 字节")
    b0, b1 = buffer[0], buffer[1]
    fin = bool(b0 & 0x80)
    opcode = b0 & 0x0F
    masked = bool(b1 & 0x80)
    length = b1 & 0x7F
    offset = 2
    if length == 126:
        if len(buffer) < offset + 2:
            raise IncompleteFrame("16 位长度字段不足")
        length = int.from_bytes(buffer[offset:offset + 2], "big")
        offset += 2
    elif length == 127:
        if len(buffer) < offset + 8:
            raise IncompleteFrame("64 位长度字段不足")
        length = int.from_bytes(buffer[offset:offset + 8], "big")
        offset += 8
    if length > max_frame:
        raise WSProtocolError(
            f"帧长度 {length} 超过浏览器单帧上限 {max_frame} 字节（TCP 协议上限 64 KB）", code=1009
        )
    if not masked:
        raise WSProtocolError("客户端帧必须带掩码")
    if len(buffer) < offset + 4:
        raise IncompleteFrame("掩码键不足 4 字节")
    mask = buffer[offset:offset + 4]
    offset += 4
    if len(buffer) < offset + length:
        raise IncompleteFrame("payload 不完整")
    data = buffer[offset:offset + length]

    decoded = bytes(byte ^ mask[index & 3] for index, byte in enumerate(data))
    if opcode == OP_CONT:
        raise WSProtocolError("不支持分片帧（continuation）")
    if not fin:
        raise WSProtocolError("不支持分片帧（FIN=0）")
    return opcode, decoded, buffer[offset + length:]


class WebSocket:
    """一条已握手的 WS 连接：发送 text/JSON，接收时自动应答 ping。"""

    def __init__(self, sock: socket.socket, *, max_frame: int = MAX_FRAME, timeout: float = 0.2):
        self.sock = sock
        self.max_frame = max_frame
        self._buf = b""
        try:
            self.sock.settimeout(timeout)
        except OSError:
            pass

    # ------------------------------------------------------------------ send
    def send(self, opcode: int, payload: bytes) -> bool:
        try:
            self.sock.settimeout(WRITE_TIMEOUT_S)
            self.sock.sendall(encode_frame(payload, opcode))
            self.sock.settimeout(0.2)
            return True
        except OSError:
            return False

    def send_json(self, obj: dict) -> bool:
        text = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
        return self.send(OP_TEXT, text.encode("utf-8"))

    def send_pong(self, payload: bytes) -> bool:
        return self.send(OP_PONG, payload)

    def close(self, code: int = 1000, reason: str = "") -> None:
        payload = code.to_bytes(2, "big") + reason.encode("utf-8")[:120]
        self.send(OP_CLOSE, payload)
        try:
            self.sock.close()
        except OSError:
            pass

    # ------------------------------------------------------------------ recv
    def recv_frame(self) -> tuple[int, bytes] | None:
        """收到一帧返回 (opcode, payload)；超时返回 None；close 帧抛 WSClosed。"""
        # v1.23：PING 以前用递归继续读（return self.recv_frame()），连着来几百个 PING
        # 就能把栈打爆（对端一个包塞很多帧即可）。改成循环处理控制帧。
        for _ in range(MAX_CONTROL_FRAMES):
            while True:
                try:
                    opcode, payload, self._buf = decode_frame(self._buf, self.max_frame)
                    break
                except IncompleteFrame:
                    try:
                        chunk = self.sock.recv(4096)
                    except socket.timeout:
                        return None
                    except OSError:
                        raise WSClosed("socket 已关闭")
                    if not chunk:
                        raise WSClosed("对端关闭 TCP")
                    self._buf += chunk

            if opcode == OP_CLOSE:
                raise WSClosed("对端发送 close 帧")
            if opcode == OP_PING:
                self.send_pong(payload)
                continue
            if opcode == OP_PONG:
                continue
            if opcode != OP_TEXT:
                raise WSProtocolError(f"不支持帧类型 0x{opcode:x}", code=1003)
            return opcode, payload
        raise WSProtocolError("控制帧过多", code=1003)

    def recv_json(self) -> dict | None:
        frame = self.recv_frame()
        if frame is None:
            return None
        try:
            data = json.loads(frame[1].decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise WSProtocolError("上行帧不是合法 UTF-8 JSON", code=1007) from exc
        if not isinstance(data, dict):
            raise WSProtocolError("上行帧必须是 JSON 对象", code=1007)
        return data
