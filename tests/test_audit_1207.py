"""2026-12-07 测评报告的三条一般问题回归用例。

对应报告条目：
- 一-1 端口越界抛未捕获 traceback → 启动期就应拦成中文 ValueError；
- 一-2 `chat.max_chars` 调大不生效（协议层 500 硬上限）→ 配置应夹进协议区间并告警；
- 一-3 学生私聊「未送达却已落库」→ 回 1015 的条目必须从库里回滚掉。

附带覆盖「配置数值缺少范围校验」（优化建议 1）的夹紧行为。
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from protocol import messages
from protocol.errors import E_CHAT_TARGET_OFFLINE
from server.main import ClassLiveServer

ROOM = "demo-room"


def _config(db_path: Path, **server_extra) -> dict:
    server = {"host": "127.0.0.1", "port": 0}
    server.update(server_extra.pop("server", {}))
    config = {
        "server": server,
        "timing": {},
        "room": {"room_id": ROOM, "title": "回归房间"},
        "storage": {"path": str(db_path)},
        "questions": [
            {
                "qid": "Q1",
                "stem": "测试题 Q1",
                "options": ["A", "B"],
                "correct": "A",
                "duration_s": 60,
            }
        ],
    }
    config.update(server_extra)
    return config


class RecordingConn:
    def __init__(self) -> None:
        self.sent: list[dict] = []
        self.student_id = None
        self.session_id = None
        self.role = None
        self.room_id = ROOM
        self.lobby = False
        self.closed = False

    def send(self, msg: dict) -> bool:
        self.sent.append(msg)
        return True

    def close(self) -> None:
        self.closed = True

    def last(self, msg_type: str) -> dict | None:
        for item in reversed(self.sent):
            if item.get("type") == msg_type:
                return item
        return None


class NoChatMessageConn(RecordingConn):
    """JOIN 等控制帧照常回，但 CHAT_MESSAGE 投递失败（模拟写缓冲溢出/连接刚断）。"""

    def send(self, msg: dict) -> bool:
        if msg.get("type") == messages.CHAT_MESSAGE:
            return False
        self.sent.append(msg)
        return True


class _ServerCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "audit.db"
        self.server: ClassLiveServer | None = None

    def tearDown(self) -> None:
        if self.server is not None:
            self.server.shutdown()
        self._tmp.cleanup()

    def make_server(self, **kwargs) -> ClassLiveServer:
        self.server = ClassLiveServer(_config(self.db_path, **kwargs))
        return self.server

    def join(self, conn: RecordingConn, student_id: str, role: str = messages.ROLE_STUDENT) -> None:
        msg = messages.make(
            messages.JOIN,
            ROOM,
            student_id=student_id,
            nickname=student_id,
            role=role,
            token=f"tok-{student_id}",
            client_ver="classlive-test",
        )
        self.server._on_message(msg, conn)
        self.assertIsNone(conn.last(messages.ERROR), f"{student_id} 加入失败")


class PortValidationTest(_ServerCase):
    """一-1：端口越界必须变成可读的中文配置错误，而不是 bind 的 OverflowError。"""

    def test_port_above_range_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            self.make_server(server={"port": 99999})
        message = str(ctx.exception)
        self.assertIn("65535", message)
        self.assertIn("99999", message)

    def test_port_negative_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            self.make_server(server={"port": -1})
        self.assertIn("65535", str(ctx.exception))

    def test_port_non_numeric_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            self.make_server(server={"port": "http"})
        self.assertIn("server.port", str(ctx.exception))

    def test_port_zero_allowed(self):
        """0 = 由系统分配，测试与本地临时实例都依赖这个语义。"""
        server = self.make_server(server={"port": 0})
        self.assertEqual(server.port, 0)


class ChatLimitTest(_ServerCase):
    """一-2：`chat.max_chars` 只能调小；调大要被夹回协议硬上限，且房间内口径一致。"""

    def test_config_above_protocol_cap_clamped(self):
        server = self.make_server(chat={"max_chars": 1000})
        self.assertEqual(server.chat_max_chars, messages.CHAT_MAX_CHARS)
        chat = server._chat_of(server.rooms[ROOM])
        self.assertEqual(chat.max_chars, messages.CHAT_MAX_CHARS, "房间内的口径没跟着夹紧")

    def test_config_below_cap_takes_effect(self):
        server = self.make_server(chat={"max_chars": 20})
        self.assertEqual(server.chat_max_chars, 20)
        chat = server._chat_of(server.rooms[ROOM])
        self.assertEqual(chat.max_chars, 20)

    def test_negative_max_chars_clamped_to_one(self):
        """旧版 -1 会静默生效 → 所有聊天都被拒，且没有任何提示。"""
        server = self.make_server(chat={"max_chars": -1})
        self.assertEqual(server.chat_max_chars, 1)


class NumericConfigClampTest(_ServerCase):
    """优化建议 1：关键数值配置加范围校验，不再静默接受异常值。"""

    def test_heartbeat_zero_clamped(self):
        server = self.make_server(timing={"heartbeat_interval_s": 0})
        self.assertEqual(server.heartbeat_interval_s, 1)

    def test_negative_room_quota_clamped(self):
        server = self.make_server(server={"max_room_students": -5})
        self.assertEqual(server.max_room_students, 0)

    def test_non_numeric_buffer_falls_back_to_default(self):
        server = self.make_server(chat={"room_buffer": "many"})
        self.assertEqual(server.chat_room_buffer, 200)

    def test_dead_after_not_earlier_than_suspect(self):
        server = self.make_server(timing={"suspect_after_s": 30, "dead_after_s": 5})
        self.assertGreater(
            server._registry_cfg["dead_after_s"], server._registry_cfg["suspect_after_s"]
        )


class ChatRollbackTest(_ServerCase):
    """一-3：回 1015（未送达）的私聊不允许留在库里。"""

    def test_undeliverable_private_chat_not_persisted(self):
        server = self.make_server()
        teacher_conn = NoChatMessageConn()
        student_conn = RecordingConn()
        self.join(teacher_conn, "T01", messages.ROLE_TEACHER)
        self.join(student_conn, "S001")

        msg = messages.make(
            messages.CHAT_SEND,
            ROOM,
            scope="private",
            to="",
            text="这条送不到老师",
            client_msg_id="cid-drop",
            mentions=[],
        )
        server._on_message(msg, student_conn)

        error = student_conn.last(messages.ERROR)
        self.assertIsNotNone(error, "投递失败没有回错误")
        self.assertEqual(error["code"], E_CHAT_TARGET_OFFLINE)

        # 落库是 fire-and-forget：等队列排空（INSERT 与回滚 DELETE 在同一条队里）
        server.store._queue.join()
        rows = server.store._run(
            "SELECT seq, text FROM chat_messages WHERE room_id = ?", (ROOM,), fetch=True
        )
        self.assertEqual(rows, [], f"未送达的消息仍然落库：{rows}")

        # 内存缓冲也不能留下幽灵消息
        history = server._chat_of(server.rooms[ROOM]).history(scope="private", peer_id="S001")
        self.assertEqual([item["text"] for item in history], [])

        # 序号应回退，下一条消息继续用同一个号（保持连续）
        chat = server._chat_of(server.rooms[ROOM])
        self.assertEqual(chat.seq, 0)

    def test_undeliverable_teacher_dm_not_persisted(self):
        """教师 → 学生的下行方向同样「未送达不落库」。"""
        server = self.make_server()
        teacher_conn = RecordingConn()
        student_conn = NoChatMessageConn()
        self.join(teacher_conn, "T01", messages.ROLE_TEACHER)
        self.join(student_conn, "S002")

        msg = messages.make(
            messages.CHAT_SEND,
            ROOM,
            scope="private",
            to="S002",
            text="这条送不到学生",
            client_msg_id="cid-drop-dm",
            mentions=[],
        )
        server._on_message(msg, teacher_conn)

        error = teacher_conn.last(messages.ERROR)
        self.assertIsNotNone(error, "投递失败没有回错误")
        self.assertEqual(error["code"], E_CHAT_TARGET_OFFLINE)

        server.store._queue.join()
        rows = server.store._run(
            "SELECT seq, text FROM chat_messages WHERE room_id = ?", (ROOM,), fetch=True
        )
        self.assertEqual(rows, [], f"未送达的教师私聊仍然落库：{rows}")


if __name__ == "__main__":
    unittest.main()
