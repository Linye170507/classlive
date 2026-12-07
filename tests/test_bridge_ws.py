"""A7 验收：浏览器桥骨架 6+ 条（对应《浏览器学生端方案》§8.1 与 W4 §5 用例 15~20）。

测试策略：进程内起真实 `ClassLiveServer`（监听随机端口）+ 真实 `Bridge`（HTTP/WS 线程），
客户端侧用手写的标准库 WS 客户端（带掩码帧、带 Origin、带 sid cookie），
被测的是「HTTP 白名单 + 握手 + 会话复用 + 上行白名单 + room_id 注入」这条真实路径。
"""

from __future__ import annotations

import base64
import json
import os
import socket
import sqlite3
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace

from clients.net_client import NetClient
from protocol import messages
from protocol.errors import E_ROLE_FORBIDDEN, E_ROOM_NOT_FOUND
from server.main import ClassLiveServer
from web import bridge as bridge_mod
from web import ws as ws_mod

ROOM = "bridge-room"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def wait_port(port: int, timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise AssertionError(f"端口 {port} 未在 {timeout}s 内就绪")


class Collector:
    """NetClient 回调收集器：按类型等待，避免 sleep 轮询。"""

    def __init__(self):
        self.items: list[dict] = []
        self._cv = threading.Condition()

    def add(self, msg: dict) -> None:
        with self._cv:
            self.items.append(msg)
            self._cv.notify_all()

    def wait(self, msg_type: str, timeout: float = 3.0) -> dict | None:
        deadline = time.monotonic() + timeout
        with self._cv:
            while True:
                for msg in self.items:
                    if msg.get("type") == msg_type:
                        return msg
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._cv.wait(remaining)


class ClientWS:
    """标准库手写 WS 客户端：握手 + 掩码 text 帧 + 解服务端非掩码帧。"""

    def __init__(
        self,
        port: int,
        sid: str,
        *,
        origin: str | None = None,
        path: str = "/ws",
        cookie: str = "sid",
    ):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=3.0)
        self._buf = b""
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        origin = origin if origin is not None else f"http://127.0.0.1:{port}"
        request = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            f"Origin: {origin}\r\n"
            f"Cookie: {cookie}={sid}\r\n"
            "\r\n"
        )
        self.sock.sendall(request.encode("ascii"))
        head = self._read_until(b"\r\n\r\n")
        text = head.decode("latin-1")
        self.status = int(text.split(" ")[1])
        self.headers = {}
        for line in text.split("\r\n")[1:]:
            name, _, value = line.partition(":")
            if name:
                self.headers[name.strip().lower()] = value.strip()
        self.expected_accept = ws_mod.compute_accept(key)

    # ------------------------------------------------------------------ io
    def _read_until(self, marker: bytes) -> bytes:
        while marker not in self._buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise AssertionError("连接在握手阶段被关闭")
            self._buf += chunk
        head, _, self._buf = self._buf.partition(marker)
        return head + marker

    def _read_exact(self, size: int) -> bytes:
        while len(self._buf) < size:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise AssertionError("连接已关闭")
            self._buf += chunk
        data, self._buf = self._buf[:size], self._buf[size:]
        return data

    def send_json(self, msg: dict) -> None:
        payload = json.dumps(msg, ensure_ascii=False).encode("utf-8")
        length = len(payload)
        head = bytes([0x81])
        if length < 126:
            head += bytes([0x80 | length])
        else:
            head += bytes([0x80 | 126]) + length.to_bytes(2, "big")
        mask = os.urandom(4)
        masked = bytes(byte ^ mask[index & 3] for index, byte in enumerate(payload))
        self.sock.sendall(head + mask + masked)

    def recv_json(self, timeout: float = 3.0) -> dict | None:
        self.sock.settimeout(timeout)
        try:
            b0, b1 = self._read_exact(2)
            length = b1 & 0x7F
            if length == 126:
                length = int.from_bytes(self._read_exact(2), "big")
            elif length == 127:
                length = int.from_bytes(self._read_exact(8), "big")
            payload = self._read_exact(length)
        except socket.timeout:
            return None
        return json.loads(payload.decode("utf-8"))

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


def http_request(port: int, path: str, extra: str = "") -> tuple[int, dict[str, str], bytes]:
    with socket.create_connection(("127.0.0.1", port), timeout=3.0) as sock:
        request = f"GET {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n{extra}\r\n"
        sock.sendall(request.encode("ascii"))
        sock.settimeout(3.0)
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
        head, _, body = data.partition(b"\r\n\r\n")
        lines = head.decode("latin-1").split("\r\n")
        status = int(lines[0].split(" ")[1])
        headers: dict[str, str] = {}
        for line in lines[1:]:
            name, _, value = line.partition(":")
            if name:
                headers[name.strip().lower()] = value.strip()
        # 头与体可能分两个包到达；按 Content-Length 补读，避免 json.loads 拿到空 body。
        try:
            need = int(headers.get("content-length", "0"))
        except ValueError:
            need = 0
        while len(body) < need:
            chunk = sock.recv(4096)
            if not chunk:
                break
            body += chunk
        return status, headers, body


class BridgeBase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.server_port = free_port()
        self.bridge_port = free_port()
        config = {
            "server": {"host": "127.0.0.1", "port": self.server_port},
            "timing": {"heartbeat_interval_s": 10, "suspect_after_s": 30, "dead_after_s": 60},
            "room": {"room_id": ROOM, "title": "浏览器桥测试房间"},
            "storage": {"path": str(root / "test.db")},
            "questions": [
                {
                    "qid": "Q1",
                    "stem": "桥测试题",
                    "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
                    "correct": "B",
                    "duration_s": 60,
                },
                {
                    "qid": "Q4",
                    "qtype": "multi",
                    "stem": "多选桥测试题",
                    "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
                    "correct": "A,C",
                    "duration_s": 60,
                },
            ],
        }
        self.server = ClassLiveServer(config)
        self._server_thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._server_thread.start()
        wait_port(self.server_port)

        self.bridge = bridge_mod.Bridge(
            host="127.0.0.1",
            port=self.bridge_port,
            server_host="127.0.0.1",
            server_port=self.server_port,
            room_id=ROOM,
            room_title="浏览器桥测试房间",
            session_dir=root / "web",
            grace_s=90.0,
            student_close_grace_s=0.4,
        )
        self.httpd = self.bridge.start_background()
        wait_port(self.bridge_port)

        self.teacher_collector = Collector()
        self.teacher = NetClient(
            "127.0.0.1", self.server_port, ROOM, on_message=self.teacher_collector.add
        )
        self._ws_clients: list[ClientWS] = []

    def tearDown(self):
        for client in self._ws_clients:
            client.close()
        self.teacher.close()
        self.bridge.shutdown()
        self.server.shutdown()
        self.httpd.server_close()
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    def get_sid(self) -> str:
        status, headers, _ = http_request(self.bridge_port, "/")
        self.assertEqual(status, 200)
        cookie = headers.get("set-cookie", "")
        self.assertTrue(cookie.startswith("sid="), cookie)
        return cookie.split(";", 1)[0].split("=", 1)[1]

    def open_ws(self, sid: str, **kwargs) -> ClientWS:
        client = ClientWS(self.bridge_port, sid, **kwargs)
        self._ws_clients.append(client)
        self.assertEqual(client.status, 101, f"握手失败: {client.status}")
        self.assertEqual(client.headers.get("sec-websocket-accept"), client.expected_accept)
        return client

    def teacher_ready(self) -> None:
        self.assertTrue(self.teacher.connect())
        self.assertTrue(self.teacher.join("T01", "老师", messages.ROLE_TEACHER, token="tok-bridge"))
        self.assertIsNotNone(self.teacher_collector.wait(messages.WELCOME))

    def browser_join(self, client: ClientWS, nickname: str = "网页学生") -> dict | None:
        client.send_json({"type": "JOIN", "nickname": nickname})
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            msg = client.recv_json(timeout=1.0)
            if msg is None:
                continue
            if msg.get("type") == "SESSION" and msg.get("joined"):
                return msg
        return None

    @staticmethod
    def recv_type(client: ClientWS, wanted: str, timeout: float = 3.0) -> dict | None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            msg = client.recv_json(timeout=1.0)
            if msg is None:
                continue
            if msg.get("type") == wanted:
                return msg
        return None


class BridgeHandshakeTest(BridgeBase):
    def test_handshake_computes_accept_and_rejects_missing_upgrade(self):
        sid = self.get_sid()
        client = self.open_ws(sid)
        self.assertEqual(client.headers.get("upgrade", "").lower(), "websocket")

        status, headers, body = http_request(
            self.bridge_port,
            "/ws",
            "Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
            "Sec-WebSocket-Version: 13\r\nOrigin: http://127.0.0.1:%d\r\n" % self.bridge_port,
        )
        self.assertEqual(status, 400, body)

    def test_origin_is_enforced(self):
        sid = self.get_sid()
        client = ClientWS(self.bridge_port, sid, origin="http://evil.example")
        self._ws_clients.append(client)
        self.assertEqual(client.status, 403)


class OriginRuleTest(unittest.TestCase):
    """S1：`--host 0.0.0.0` 时必须与本次请求 Host 同源，不能只看端口。"""

    def test_wildcard_bind_requires_same_origin_as_request_host(self):
        bridge = bridge_mod.Bridge(host="0.0.0.0", port=8080)
        self.assertTrue(bridge._origin_ok("http://192.168.1.10:8080", "192.168.1.10:8080"))
        self.assertTrue(bridge._origin_ok("https://ClassLive.local:8080", "classlive.local:8080"))
        self.assertFalse(bridge._origin_ok("http://evil.example:8080", "192.168.1.10:8080"))
        self.assertFalse(bridge._origin_ok("http://192.168.1.10:9999", "192.168.1.10:8080"))
        self.assertFalse(bridge._origin_ok("", "192.168.1.10:8080"))
        self.assertFalse(bridge._origin_ok("http://192.168.1.10:8080", ""))

    def test_loopback_bind_allows_only_local_origins(self):
        bridge = bridge_mod.Bridge(host="127.0.0.1", port=8080)
        for origin in ("http://127.0.0.1:8080", "http://localhost:8080"):
            self.assertTrue(bridge._origin_ok(origin, "127.0.0.1:8080"))
        for origin in ("http://evil.example:8080", "http://127.0.0.1:9999", "ftp://127.0.0.1:8080"):
            self.assertFalse(bridge._origin_ok(origin, "127.0.0.1:8080"))


class BridgeHttpTest(BridgeBase):
    def test_root_sets_cookie_and_session_endpoint(self):
        sid = self.get_sid()
        status, _, body = http_request(
            self.bridge_port, "/api/session", extra=f"Cookie: sid={sid}\r\n"
        )
        self.assertEqual(status, 200)
        payload = json.loads(body.decode("utf-8"))
        self.assertEqual(payload["room_id"], ROOM)
        self.assertIn("room_title", payload)

    def test_static_traversal_is_forbidden(self):
        status, _, _ = http_request(self.bridge_port, "/../../etc/passwd")
        self.assertEqual(status, 403)
        status, _, _ = http_request(self.bridge_port, "/etc/passwd")
        self.assertEqual(status, 404)

    def test_healthz(self):
        status, _, body = http_request(self.bridge_port, "/healthz")
        self.assertEqual(status, 200)
        self.assertTrue(json.loads(body.decode("utf-8"))["ok"])

    def test_query_sid_is_ignored(self):
        """`?sid=` 不能复用会话：sid 只认 Cookie，防止查询串泄露/借号。"""
        sid = self.get_sid()
        status, _, body = http_request(self.bridge_port, f"/api/session?sid={sid}")
        self.assertEqual(status, 200)
        payload = json.loads(body.decode("utf-8"))
        self.assertEqual(payload["student_id"], "")

    def test_query_sid_does_not_open_ws(self):
        """WS 握手带 `?sid=` 但无 Cookie → 403（必须先访问 `/` 拿 Cookie）。"""
        sid = self.get_sid()
        status, _, _ = http_request(
            self.bridge_port,
            f"/ws?sid={sid}",
            "Connection: Upgrade\r\nUpgrade: websocket\r\n"
            "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
            "Sec-WebSocket-Version: 13\r\nOrigin: http://127.0.0.1:%d\r\n" % self.bridge_port,
        )
        self.assertEqual(status, 403)


class BridgeWsTest(BridgeBase):
    def test_join_receives_session_and_question(self):
        self.teacher_ready()
        sid = self.get_sid()
        client = self.open_ws(sid)
        session = self.browser_join(client)
        self.assertIsNotNone(session)
        self.assertEqual(session["student_id"], f"web-{sid[:12]}")

        self.teacher.send(messages.make(messages.Q_START, ROOM, qid="Q1"))
        self.assertIsNotNone(self.teacher_collector.wait(messages.Q_STARTED))
        started = self.recv_type(client, messages.Q_STARTED)
        self.assertIsNotNone(started)
        self.assertEqual(started["qid"], "Q1")
        self.assertEqual(len(started["options"]), 4)

    def test_same_sid_reuses_one_tcp_join(self):
        self.teacher_ready()
        sid = self.get_sid()
        first = self.open_ws(sid)
        self.browser_join(first)
        second = self.open_ws(sid)
        session2 = self.browser_join(second)

        stored = self.bridge.sessions[sid]
        self.assertEqual(stored.refs, 2)
        self.assertIsNotNone(session2)
        self.assertEqual(session2["session_id"], stored.session_id)
        self.assertEqual(stored.student_id, f"web-{sid[:12]}")

    def test_upstream_allowlist_rejects_q_start(self):
        self.teacher_ready()
        sid = self.get_sid()
        client = self.open_ws(sid)
        self.assertIsNotNone(self.browser_join(client))

        client.send_json({"type": messages.Q_START, "qid": "Q1"})
        error = self.recv_type(client, messages.ERROR)
        self.assertIsNotNone(error)
        self.assertEqual(error["code"], E_ROLE_FORBIDDEN)
        self.assertIsNone(self.recv_type(client, messages.Q_CLOSED, timeout=0.8))

    def test_question_snapshot_on_late_connect(self):
        self.teacher_ready()
        sid = self.get_sid()
        self.teacher.send(messages.make(messages.Q_START, ROOM, qid="Q1"))
        self.assertIsNotNone(self.teacher_collector.wait(messages.Q_STARTED))

        client = self.open_ws(sid)
        self.assertIsNotNone(self.browser_join(client))
        started = self.recv_type(client, messages.Q_STARTED)
        self.assertIsNotNone(started)
        self.assertEqual(started["qid"], "Q1")

    def test_submit_is_acknowledged_without_client_room_id(self):
        self.teacher_ready()
        sid = self.get_sid()
        client = self.open_ws(sid)
        self.assertIsNotNone(self.browser_join(client))

        self.teacher.send(messages.make(messages.Q_START, ROOM, qid="Q1"))
        self.assertIsNotNone(self.teacher_collector.wait(messages.Q_STARTED))
        self.assertIsNotNone(self.recv_type(client, messages.Q_STARTED))

        client.send_json(
            {"type": messages.SUBMIT, "qid": "Q1", "answer": "B", "nonce": "n-bridge", "local_ts": 1}
        )
        ack = self.recv_type(client, messages.SUBMIT_ACK)
        self.assertIsNotNone(ack)
        self.assertEqual(ack["qid"], "Q1")

    def test_submit_shape_is_validated_locally(self):
        self.teacher_ready()
        sid = self.get_sid()
        client = self.open_ws(sid)
        self.assertIsNotNone(self.browser_join(client))
        # 多选题要求 answer 为 list；这里故意发 str（"A,C"），桥应在本地回 1009，
        # 不把非法形状转发给服务端（否则会被判成 1007 语义错误）。
        self.teacher.send(messages.make(messages.Q_START, ROOM, qid="Q4"))
        self.assertIsNotNone(self.recv_type(client, messages.Q_STARTED))

        client.send_json({"type": messages.SUBMIT, "qid": "Q4", "answer": "A,C", "nonce": "n1"})
        error = self.recv_type(client, messages.ERROR)
        self.assertIsNotNone(error)
        self.assertEqual(error["code"], 1009)

    def test_multi_over_4_items_is_1007_from_server(self):
        """>4 项的数组形状合法，桥直接透传，由 room 统一回 1007（与填空超长一致）。"""
        self.teacher_ready()
        sid = self.get_sid()
        client = self.open_ws(sid)
        self.assertIsNotNone(self.browser_join(client))
        self.teacher.send(messages.make(messages.Q_START, ROOM, qid="Q4"))
        self.assertIsNotNone(self.teacher_collector.wait(messages.Q_STARTED))
        self.assertIsNotNone(self.recv_type(client, messages.Q_STARTED))

        client.send_json(
            {"type": messages.SUBMIT, "qid": "Q4", "answer": ["A", "B", "C", "D", "A"], "nonce": "n5"}
        )
        error = self.recv_type(client, messages.ERROR)
        self.assertIsNotNone(error)
        self.assertEqual(error["code"], 1007)

    # ------------------------------------------------------------------ W5 A2 追加
    def test_submit_still_acked_after_bridge_loses_last_q(self):
        """桥重启后 `last_q=None` 时，合法提交不得被本地误判 1009（W5 §2.1.6 缺口 A）。"""
        stub = SimpleNamespace(last_q=None)
        self.assertTrue(bridge_mod.Bridge._valid_submit(stub, {"qid": "Q1", "answer": "B"}))
        self.assertTrue(bridge_mod.Bridge._valid_submit(stub, {"qid": "Q4", "answer": ["A", "C"]}))
        self.assertFalse(bridge_mod.Bridge._valid_submit(stub, {"qid": "", "answer": "B"}))
        self.assertFalse(bridge_mod.Bridge._valid_submit(stub, {"qid": "Q1", "answer": 123}))

        # 端到端：清空桥内会话的 last_q（等价于桥重启后内存丢失），提交仍由服务端 ACK
        self.teacher_ready()
        sid = self.get_sid()
        client = self.open_ws(sid)
        self.assertIsNotNone(self.browser_join(client))
        self.teacher.send(messages.make(messages.Q_START, ROOM, qid="Q1"))
        self.assertIsNotNone(self.teacher_collector.wait(messages.Q_STARTED))
        self.assertIsNotNone(self.recv_type(client, messages.Q_STARTED))

        self.bridge.sessions[sid].last_q = None
        client.send_json(
            {"type": messages.SUBMIT, "qid": "Q1", "answer": "B", "nonce": "n-restart", "local_ts": 1}
        )
        ack = self.recv_type(client, messages.SUBMIT_ACK)
        self.assertIsNotNone(ack, "last_q=None 时合法提交必须仍能拿到 ACK")
        self.assertEqual(ack["qid"], "Q1")
        self.assertIsNone(self.recv_type(client, messages.ERROR, timeout=0.5))

    def test_resync_state_is_passed_through(self):
        """浏览器发 `RESYNC` 后必须收到服务端 `RESYNC_STATE`（含 my_submission）。"""
        self.teacher_ready()
        sid = self.get_sid()
        client = self.open_ws(sid)
        self.assertIsNotNone(self.browser_join(client))
        self.teacher.send(messages.make(messages.Q_START, ROOM, qid="Q1"))
        self.assertIsNotNone(self.teacher_collector.wait(messages.Q_STARTED))
        self.assertIsNotNone(self.recv_type(client, messages.Q_STARTED))

        client.send_json(
            {"type": messages.SUBMIT, "qid": "Q1", "answer": "B", "nonce": "n-resync", "local_ts": 1}
        )
        self.assertIsNotNone(self.recv_type(client, messages.SUBMIT_ACK))

        client.send_json({"type": messages.RESYNC, "qid": "Q1"})
        state = self.recv_type(client, messages.RESYNC_STATE)
        self.assertIsNotNone(state, "RESYNC 必须透传到浏览器")
        self.assertEqual(state["qid"], "Q1")
        self.assertIsNotNone(state["my_submission"])
        self.assertEqual(state["my_submission"]["answer"], "B")


def http_post_json(
    port: int, path: str, payload: dict, cookie: str = ""
) -> tuple[int, dict[str, str], bytes]:
    body = json.dumps(payload).encode("utf-8")
    extra = f"Cookie: {cookie}\r\n" if cookie else ""
    with socket.create_connection(("127.0.0.1", port), timeout=3.0) as sock:
        request = (
            f"POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\n"
            f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n{extra}\r\n"
        ).encode("utf-8") + body
        sock.sendall(request)
        sock.settimeout(3.0)
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
        head, _, rest = data.partition(b"\r\n\r\n")
        lines = head.decode("latin-1").split("\r\n")
        status = int(lines[0].split(" ")[1])
        headers: dict[str, str] = {}
        for line in lines[1:]:
            name, _, value = line.partition(":")
            if name:
                headers[name.strip().lower()] = value.strip()
        try:
            need = int(headers.get("content-length", "0"))
        except ValueError:
            need = 0
        while len(rest) < need:
            chunk = sock.recv(4096)
            if not chunk:
                break
            rest += chunk
        return status, headers, rest


class _FakeTcp:
    """冒充 NetClient：只关心 auto_reconnect / close / room_id 是否被正确处理。"""

    def __init__(self, room_id: str = ROOM) -> None:
        self.room_id = room_id
        self.auto_reconnect = True
        self.is_connected = True
        self.closed = False

    def close(self) -> None:
        self.closed = True
        self.is_connected = False


class RoomGoneRecoveryTest(BridgeBase):
    """v1.23：房间被删后学生不能再被僵尸 TCP 卡住。"""

    def _student_session(self, room_id: str = ROOM):
        sid = self.get_sid()
        session = self.bridge._get_session(sid, messages.ROLE_STUDENT, room_id=room_id)
        self.assertIsNotNone(session)
        return session

    def test_room_switch_allowed_while_stale_tcp_alive(self):
        session = self._student_session()
        session.client = _FakeTcp()
        session.join_sent = False
        again = self.bridge._get_session(session.sid, messages.ROLE_STUDENT, room_id="lab-b")
        self.assertEqual(again.room_id, "lab-b", "未加入时带着 ?room=B 过来却没换房")

    def test_room_not_found_kills_reconnect_loop(self):
        session = self._student_session()
        fake = _FakeTcp()
        session.client = fake
        session.join_sent = False
        self.bridge._on_server_message(
            session,
            {
                "type": messages.ERROR,
                "code": E_ROOM_NOT_FOUND,
                "msg": "房间不存在",
                "room_id": ROOM,
            },
        )
        self.assertIsNone(session.client, "僵尸连接没有被摘掉")
        self.assertFalse(fake.auto_reconnect, "自动重连没关掉，会一直 PING 已删除的房间")
        self.assertTrue(fake.closed)

    def test_ensure_client_rebuilds_when_room_changed(self):
        """换房后不能复用绑在旧房间上的 TCP，否则 JOIN 会打到已删除的房间。"""
        session = self._student_session()
        stale = _FakeTcp(room_id="old-room")
        session.client = stale
        session.join_sent = False
        session.room_id = "lab-b"

        client = self.bridge._ensure_client(session)
        self.assertIsNotNone(client)
        self.assertTrue(stale.closed, "旧房间的 TCP 没关掉")
        self.assertFalse(stale.auto_reconnect)
        self.assertIsNot(session.client, stale)
        self.assertEqual(session.client.room_id, "lab-b")
        session.client.close()


class RoomTitleTest(BridgeBase):
    """v1.22：页头「房间 X · Y」的 Y 要取大厅列表里的真实标题。"""

    def test_title_from_lobby_cache(self):
        self.bridge._lobby_rooms = [{"room_id": "room-2", "title": "计算机网络"}]
        self.assertEqual(self.bridge._room_title("room-2"), "计算机网络")
        self.assertEqual(self.bridge._room_title(ROOM), "浏览器桥测试房间")
        self.assertEqual(self.bridge._room_title("missing"), "missing")


class TeacherPageStaticTest(unittest.TestCase):
    """教师页批量发题的入口不能被悄悄删掉（v1.22 修复幽灵勾选时加的控件）。"""

    def test_batch_selection_helpers_present(self):
        html = (bridge_mod.STATIC_ROOT / "teacher.html").read_text(encoding="utf-8")
        self.assertIn('id="checkall"', html)
        self.assertIn("function pruneChecked", html)
        self.assertIn("function draftQids", html)


class TeacherBridgeTest(BridgeBase):
    """教师端浏览器：/teacher + /ws/teacher + 共享 TeacherHub + 口令校验。"""

    def get_teacher_sid(self) -> str:
        status, headers, body = http_request(self.bridge_port, "/teacher")
        self.assertEqual(status, 200)
        self.assertIn("ClassLive 教师端", body.decode("utf-8"))
        cookie = headers.get("set-cookie", "")
        self.assertTrue(cookie.startswith("tsid="), cookie)
        return cookie.split(";", 1)[0].split("=", 1)[1]

    def open_teacher_ws(self, sid: str) -> ClientWS:
        client = ClientWS(self.bridge_port, sid, path="/ws/teacher", cookie="tsid")
        self._ws_clients.append(client)
        self.assertEqual(client.status, 101, f"教师端握手失败: {client.status}")
        return client

    def teacher_browser_join(self, client: ClientWS) -> dict | None:
        client.send_json({"type": "JOIN"})
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            msg = client.recv_json(timeout=1.0)
            if msg is None:
                continue
            if msg.get("type") == "SESSION" and msg.get("joined"):
                return msg
        return None

    def test_teacher_page_and_session_endpoint(self):
        sid = self.get_teacher_sid()
        status, _, body = http_request(
            self.bridge_port, "/api/teacher/session", extra=f"Cookie: tsid={sid}\r\n"
        )
        self.assertEqual(status, 200)
        payload = json.loads(body.decode("utf-8"))
        self.assertTrue(payload["authorized"])
        self.assertFalse(payload["required"])
        self.assertEqual(payload["teacher_id"], self.bridge.teacher_id)

    def test_teacher_can_start_question_and_receive_stats(self):
        client = self.open_teacher_ws(self.get_teacher_sid())
        session = self.teacher_browser_join(client)
        self.assertIsNotNone(session)
        welcome = self.recv_type(client, messages.WELCOME)
        self.assertIsNotNone(welcome)
        self.assertIn("Q1", [item["qid"] for item in welcome["questions"]])

        client.send_json({"type": messages.Q_START, "qid": "Q1", "duration_s": 30})
        started = self.recv_type(client, messages.Q_STARTED)
        self.assertIsNotNone(started)
        self.assertEqual(started["qid"], "Q1")
        stats = self.recv_type(client, messages.STATS)
        self.assertIsNotNone(stats)
        self.assertEqual(stats["qid"], "Q1")

    def test_two_teacher_tabs_share_one_client(self):
        sid_a = self.get_teacher_sid()
        sid_b = self.get_teacher_sid()
        client_a = self.open_teacher_ws(sid_a)
        client_b = self.open_teacher_ws(sid_b)
        self.assertIsNotNone(self.teacher_browser_join(client_a))
        self.assertIsNotNone(self.teacher_browser_join(client_b))
        self.assertIs(self.bridge.teacher_hub.client is not None, True)
        # 两条浏览器连接共用同一个 NetClient：第二条 JOIN 不应触发新的 TCP 会话
        self.assertEqual(self.bridge.teacher_hub.client.is_connected, True)

        client_a.send_json({"type": messages.Q_START, "qid": "Q1", "duration_s": 30})
        self.assertIsNotNone(self.recv_type(client_b, messages.Q_STARTED))

    def test_teacher_cannot_submit(self):
        client = self.open_teacher_ws(self.get_teacher_sid())
        self.assertIsNotNone(self.teacher_browser_join(client))
        client.send_json({"type": messages.SUBMIT, "qid": "Q1", "answer": "B", "nonce": "x", "local_ts": 1})
        error = self.recv_type(client, messages.ERROR)
        self.assertIsNotNone(error)
        self.assertEqual(error["code"], E_ROLE_FORBIDDEN)

    def test_teacher_can_define_edit_and_delete_question(self):
        client = self.open_teacher_ws(self.get_teacher_sid())
        self.assertIsNotNone(self.teacher_browser_join(client))
        self.assertIsNotNone(self.recv_type(client, messages.WELCOME))

        client.send_json({
            "type": messages.Q_DEFINE,
            "qtype": "single",
            "stem": "浏览器上传的题目",
            "options": ["甲", "乙"],
            "correct": "B",
            "accept": [],
            "duration_s": 45,
        })
        defined = self.recv_type(client, messages.Q_DEFINED)
        self.assertIsNotNone(defined)
        qid = defined["qid"]
        self.assertEqual(defined["stem"], "浏览器上传的题目")
        self.assertEqual(defined["options"], ["甲", "乙"])

        client.send_json({
            "type": messages.Q_DEFINE,
            "qid": qid,
            "qtype": "fill",
            "stem": "填空题也能编辑",
            "options": [],
            "correct": "TCP",
            "accept": ["TCP", "tcp"],
            "duration_s": 30,
        })
        edited = self.recv_type(client, messages.Q_DEFINED)
        self.assertIsNotNone(edited)
        self.assertEqual(edited["qid"], qid)
        self.assertEqual(edited["qtype"], "fill")
        self.assertEqual(edited["accept"], ["TCP", "tcp"])

        client.send_json({"type": messages.Q_DEFINE, "qtype": "single", "stem": "", "options": ["A", "B"], "correct": "A", "duration_s": 30})
        error = self.recv_type(client, messages.ERROR)
        self.assertIsNotNone(error)
        self.assertEqual(error["code"], 1009)

        client.send_json({"type": messages.Q_DELETE, "qid": qid})
        removed = self.recv_type(client, messages.Q_REMOVED)
        self.assertIsNotNone(removed)
        self.assertEqual(removed["qid"], qid)

    def test_student_join_broadcasts_online_count_to_teacher(self):
        teacher = self.open_teacher_ws(self.get_teacher_sid())
        self.assertIsNotNone(self.teacher_browser_join(teacher))
        self.assertIsNotNone(self.recv_type(teacher, messages.WELCOME))

        student = self.open_ws(self.get_sid())
        self.assertIsNotNone(self.browser_join(student))

        deadline = time.monotonic() + 3.0
        online_stat = None
        while time.monotonic() < deadline:
            msg = teacher.recv_json(timeout=1.0)
            if msg is None:
                continue
            if msg.get("type") == messages.STATS and int(msg.get("online") or 0) >= 1:
                online_stat = msg
                break
        self.assertIsNotNone(online_stat, "学生加入后教师端没有收到 online>=1 的 STATS")
        self.assertEqual(online_stat["online_students"][0]["nickname"], "网页学生")

    def test_teacher_refresh_replays_latest_online_count(self):
        teacher_a = self.open_teacher_ws(self.get_teacher_sid())
        self.assertIsNotNone(self.teacher_browser_join(teacher_a))
        self.assertIsNotNone(self.recv_type(teacher_a, messages.WELCOME))

        student = self.open_ws(self.get_sid())
        self.assertIsNotNone(self.browser_join(student))

        deadline = time.monotonic() + 3.0
        saw_online = False
        while time.monotonic() < deadline:
            msg = teacher_a.recv_json(timeout=1.0)
            if msg is None:
                continue
            if msg.get("type") == messages.STATS and int(msg.get("online") or 0) >= 1:
                saw_online = True
                break
        self.assertTrue(saw_online, "教师端未收到在线人数更新")

        # 模拟老师刷新页面：旧 WS 断开，新 WS 复用同一个 TeacherHub，只能靠缓存回放
        teacher_a.close()
        time.sleep(0.2)
        teacher_b = self.open_teacher_ws(self.get_teacher_sid())
        deadline = time.monotonic() + 3.0
        seen_online = 0
        while time.monotonic() < deadline:
            msg = teacher_b.recv_json(timeout=1.0)
            if msg is None:
                continue
            if msg.get("type") == messages.STATS:
                seen_online = max(seen_online, int(msg.get("online") or 0))
                if seen_online >= 1:
                    break
        self.assertGreaterEqual(seen_online, 1, "刷新后回放没有带上在线人数")

    def test_student_can_leave_room_and_rejoin(self):
        teacher = self.open_teacher_ws(self.get_teacher_sid())
        self.assertIsNotNone(self.teacher_browser_join(teacher))
        self.assertIsNotNone(self.recv_type(teacher, messages.WELCOME))

        student = self.open_ws(self.get_sid())
        self.assertIsNotNone(self.browser_join(student))

        def wait_online(target: int) -> bool:
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                msg = teacher.recv_json(timeout=1.0)
                if msg is None:
                    continue
                if msg.get("type") == messages.STATS and int(msg.get("online", 0)) == target:
                    return True
            return False

        self.assertTrue(wait_online(1), "学生加入后教师端在线人数未变为 1")

        student.send_json({"type": "LEAVE"})
        left = None
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            msg = student.recv_json(timeout=1.0)
            if msg is None:
                continue
            if msg.get("type") == "SESSION" and msg.get("left"):
                left = msg
                break
        self.assertIsNotNone(left, "学生退出后没有收到 SESSION left")
        self.assertFalse(left["joined"])
        self.assertTrue(wait_online(0), "学生退出后教师端在线人数未回落为 0")

        # 同一 bridge 会话可再次加入（服务端在保留期内认领旧会话）
        self.assertIsNotNone(self.browser_join(student), "退出后无法重新加入")
        self.assertTrue(wait_online(1), "重新加入后教师端在线人数未恢复为 1")

    def test_closing_student_page_auto_leaves_room(self):
        teacher = self.open_teacher_ws(self.get_teacher_sid())
        self.assertIsNotNone(self.teacher_browser_join(teacher))
        self.assertIsNotNone(self.recv_type(teacher, messages.WELCOME))

        student = self.open_ws(self.get_sid())
        self.assertIsNotNone(self.browser_join(student))

        def wait_online(target: int) -> bool:
            deadline = time.monotonic() + 4.0
            while time.monotonic() < deadline:
                msg = teacher.recv_json(timeout=1.0)
                if msg is None:
                    continue
                if msg.get("type") == messages.STATS and int(msg.get("online", 0)) == target:
                    return True
            return False

        self.assertTrue(wait_online(1), "学生加入后教师端在线人数未变为 1")
        student.close()   # 模拟关闭浏览器页面：不发 LEAVE，只断 WS
        self.assertTrue(wait_online(0), "关闭页面后教师端在线人数没有自动回落为 0")

    def test_new_class_opens_new_room_and_notifies_old_students(self):
        tsid = self.get_teacher_sid()
        teacher = self.open_teacher_ws(tsid)
        self.assertIsNotNone(self.teacher_browser_join(teacher))
        self.assertIsNotNone(self.recv_type(teacher, messages.WELCOME))

        sid = self.get_sid()
        student = self.open_ws(sid)
        self.assertIsNotNone(self.browser_join(student))

        def wait_online(target: int, timeout: float = 4.0) -> tuple[bool, list[int]]:
            deadline = time.monotonic() + timeout
            seen: list[int] = []
            while time.monotonic() < deadline:
                msg = teacher.recv_json(timeout=1.0)
                if msg is None:
                    continue
                if msg.get("type") == messages.STATS:
                    online = int(msg.get("online", -1))
                    seen.append(online)
                    if online == target:
                        return True, seen
            return False, seen

        ok, seen = wait_online(1)
        self.assertTrue(ok, f"学生加入后教师端在线人数未变为 1: {seen}")

        teacher.send_json({"type": "ROOM_NEW"})

        # 教师侧：服务端另开了新房间，教师端据此切换（浏览器跳 /teacher?room=<新房间>）
        created = self.recv_type(teacher, messages.ROOM_CREATED)
        self.assertIsNotNone(created, "新建课堂没有返回新房间")
        new_room = str(created.get("room_id") or "")
        self.assertTrue(new_room, created)
        self.assertNotEqual(new_room, ROOM, "新课堂应是一个新房间号")
        self.assertEqual(created.get("previous_room_id"), ROOM)

        # 学生侧：收到「老师已开启新课堂」提醒，里面带新房间号
        reset = self.recv_type(student, messages.ROOM_RESET)
        self.assertIsNotNone(reset, "旧房间的学生没有收到提醒")
        self.assertTrue(reset.get("new_room"), reset)
        self.assertEqual(reset.get("next_room_id"), new_room)

        # 学生没有被踢：旧房间不会出现「在线 0」的 STATS，学生会话也仍然在线
        zero_seen = False
        deadline = time.monotonic() + 1.5
        while time.monotonic() < deadline:
            msg = teacher.recv_json(timeout=0.5)
            if msg is None:
                continue
            if msg.get("type") == messages.STATS and int(msg.get("online", -1)) == 0:
                zero_seen = True
        self.assertFalse(zero_seen, "旧房间的学生被踢出了（在线人数归零）")

        # 学生想进新房间：必须先退出旧房间（桥此时才允许换房），再带 ?room= 重新加入
        student.send_json({"type": "LEAVE"})
        left = None
        deadline = time.monotonic() + 4.0
        while time.monotonic() < deadline:
            msg = student.recv_json(timeout=1.0)
            if msg is None:
                continue
            if msg.get("type") == "SESSION" and msg.get("left"):
                left = msg
                break
        self.assertIsNotNone(left, "学生退出旧房间没有收到确认")
        self.assertFalse(left["joined"])
        self.assertTrue(wait_online(0), "学生退出后旧房间在线人数没有回落为 0")

        reborn = self.open_ws(sid, path="/ws?room=" + new_room)
        joined = self.browser_join(reborn)
        self.assertIsNotNone(joined, "学生无法加入老师的新房间")
        self.assertEqual(joined.get("room_id"), new_room, "学生没有加入新房间")

        # 教师端同样靠 ?room= 换房（浏览器跳 /teacher?room=<新房间>）
        teacher_new = self.open_ws(tsid, path="/ws/teacher?room=" + new_room, cookie="tsid")
        switched = self.teacher_browser_join(teacher_new)
        self.assertIsNotNone(switched, "教师无法切到新房间")
        self.assertEqual(switched.get("room_id"), new_room)
        welcome = self.recv_type(teacher_new, messages.WELCOME)
        self.assertIsNotNone(welcome, "新房间没有回 WELCOME")
        self.assertEqual(welcome.get("room_id"), new_room)

    def test_teacher_token_is_required_when_configured(self):
        port = free_port()
        bridge = bridge_mod.Bridge(
            host="127.0.0.1",
            port=port,
            server_host="127.0.0.1",
            server_port=self.server_port,
            room_id=ROOM,
            room_title="浏览器桥测试房间",
            session_dir=Path(self._tmp.name) / "web2",
            teacher_token="secret-code",
        )
        httpd = bridge.start_background()
        try:
            wait_port(port)
            status, headers, _ = http_request(port, "/api/teacher/session")
            self.assertEqual(status, 200)
            tsid = headers.get("set-cookie", "").split(";", 1)[0].split("=", 1)[1]
            payload = json.loads(http_request(
                port, "/api/teacher/session", extra=f"Cookie: tsid={tsid}\r\n"
            )[2].decode("utf-8"))
            self.assertTrue(payload["required"])
            self.assertFalse(payload["authorized"])

            # 未通过口令：WS 握手直接 403
            denied = ClientWS(port, tsid, path="/ws/teacher", cookie="tsid")
            self._ws_clients.append(denied)
            self.assertEqual(denied.status, 403)

            status, _, _ = http_post_json(port, "/api/teacher/login", {"code": "wrong"}, f"tsid={tsid}")
            self.assertEqual(status, 403)
            status, _, body = http_post_json(port, "/api/teacher/login", {"code": "secret-code"}, f"tsid={tsid}")
            self.assertEqual(status, 200, body)

            client = ClientWS(port, tsid, path="/ws/teacher", cookie="tsid")
            self._ws_clients.append(client)
            self.assertEqual(client.status, 101)
            self.assertIsNotNone(self.teacher_browser_join(client))
        finally:
            bridge.shutdown()
            httpd.server_close()


class ChatBridgeTest(BridgeBase):
    """v1.23：浏览器端的聊天链路——白名单、定向投递、不串人。"""

    def _assert_no_type(self, client: ClientWS, wanted: str, timeout: float = 1.2) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            msg = client.recv_json(timeout=0.4)
            if msg is None:
                continue
            self.assertNotEqual(
                msg.get("type"), wanted, f"不应收到 {wanted}: {msg}"
            )

    def test_student_chat_reaches_teacher(self):
        self.teacher_ready()
        sid = self.get_sid()
        student = self.open_ws(sid)
        session = self.browser_join(student)
        self.assertIsNotNone(session)

        student.send_json(
            {
                "type": messages.CHAT_SEND,
                "scope": "room",
                "to": "",
                "text": "老师，第三题没看懂",
                "client_msg_id": "abc123",
                "mentions": [],
            }
        )
        echo = self.recv_type(student, messages.CHAT_MESSAGE)
        self.assertIsNotNone(echo, "学生没有收到自己的回显")
        self.assertEqual(echo["text"], "老师，第三题没看懂")
        self.assertEqual(echo["client_msg_id"], "abc123")

        seen = self.teacher_collector.wait(messages.CHAT_MESSAGE)
        self.assertIsNotNone(seen, "老师端没有收到频道消息")
        self.assertEqual(seen["text"], "老师，第三题没看懂")

    def test_private_chat_is_not_visible_to_other_student(self):
        self.teacher_ready()
        student_a = self.open_ws(self.get_sid())
        session_a = self.browser_join(student_a, "甲")
        self.assertIsNotNone(session_a)
        student_b = self.open_ws(self.get_sid())
        self.assertIsNotNone(self.browser_join(student_b, "乙"))
        self.assertNotEqual(session_a.get("student_id"), "")

        student_a.send_json(
            {
                "type": messages.CHAT_SEND,
                "scope": "private",
                "to": "",
                "text": "老师，我的答案是 A，对吗",
                "client_msg_id": "dm-1",
                "mentions": [],
            }
        )
        self.assertIsNotNone(self.recv_type(student_a, messages.CHAT_MESSAGE))
        self.assertIsNotNone(self.teacher_collector.wait(messages.CHAT_MESSAGE))
        self._assert_no_type(student_b, messages.CHAT_MESSAGE)

    def test_teacher_private_reaches_only_target(self):
        self.teacher_ready()
        sid_a = self.get_sid()
        student_a = self.open_ws(sid_a)
        session_a = self.browser_join(student_a, "甲")
        self.assertIsNotNone(session_a)
        sid_b = self.get_sid()
        student_b = self.open_ws(sid_b)
        self.assertIsNotNone(self.browser_join(student_b, "乙"))

        target = str(session_a.get("student_id"))
        self.teacher.send(
            messages.make(
                messages.CHAT_SEND,
                ROOM,
                scope="private",
                to=target,
                text="甲同学，课后留一下",
                client_msg_id="t-dm-1",
                mentions=[],
            )
        )
        got = self.recv_type(student_a, messages.CHAT_MESSAGE)
        self.assertIsNotNone(got, "目标学生没有收到老师私聊")
        self.assertEqual(got["text"], "甲同学，课后留一下")
        self._assert_no_type(student_b, messages.CHAT_MESSAGE)


class TabIdentityTest(BridgeBase):
    """v1.26：同一浏览器的不同标签页要算作不同学生（Cookie 共享、标签页 id 不同）。"""

    def test_two_tabs_same_cookie_are_two_students(self):
        self.teacher_ready()
        sid = self.get_sid()
        tab_a = self.open_ws(sid, path=f"/ws?room={ROOM}&t=aaaaaaaa")
        session_a = self.browser_join(tab_a, "网页甲")
        tab_b = self.open_ws(sid, path=f"/ws?room={ROOM}&t=bbbbbbbb")
        session_b = self.browser_join(tab_b, "网页乙")

        self.assertIsNotNone(session_a)
        self.assertIsNotNone(session_b)
        self.assertNotEqual(
            session_a["student_id"], session_b["student_id"], "两个标签页被当成了同一个学生"
        )
        self.assertEqual(len(self.server.rooms[ROOM].registry.students()), 2)

    def test_teacher_can_message_web_student(self):
        """教师端 → 浏览器学生：私聊与全班广播都要能送达。"""
        self.teacher_ready()
        ws = self.open_ws(self.get_sid(), path=f"/ws?room={ROOM}&t=dddddddd")
        session = self.browser_join(ws, "网页甲")
        self.assertIsNotNone(session)

        self.teacher.send(
            messages.make(
                messages.CHAT_SEND,
                ROOM,
                scope="private",
                to=str(session["student_id"]),
                text="同学你好",
                client_msg_id="t-dm",
                mentions=[],
            )
        )
        got = self.recv_type(ws, messages.CHAT_MESSAGE)
        self.assertIsNotNone(got, "浏览器学生没有收到教师私聊")
        self.assertEqual(got["text"], "同学你好")

        self.teacher.send(
            messages.make(
                messages.CHAT_SEND,
                ROOM,
                scope="room",
                to="",
                text="大家看这里",
                client_msg_id="t-room",
                mentions=["@all"],
            )
        )
        broadcast = self.recv_type(ws, messages.CHAT_MESSAGE)
        self.assertIsNotNone(broadcast, "浏览器学生没有收到课堂频道消息")
        self.assertEqual(broadcast["text"], "大家看这里")

    def test_same_tab_reuses_session(self):
        self.teacher_ready()
        sid = self.get_sid()
        first = self.open_ws(sid, path=f"/ws?room={ROOM}&t=cccccccc")
        session_a = self.browser_join(first, "网页甲")
        first.close()

        again = self.open_ws(sid, path=f"/ws?room={ROOM}&t=cccccccc")
        session_b = self.browser_join(again, "网页甲")
        self.assertIsNotNone(session_a)
        self.assertIsNotNone(session_b)
        self.assertEqual(session_a["student_id"], session_b["student_id"])
        self.assertEqual(len(self.server.rooms[ROOM].registry.students()), 1, "同一标签页刷新不应多出一个学生")


if __name__ == "__main__":
    unittest.main()
