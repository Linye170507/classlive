"""v1.24 健壮性修复的回归测试（F1 / S1 / G1 / G4 / O1）。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from protocol import messages
from protocol.errors import (
    E_AUTH_FAILED,
    E_BAD_REQUEST,
    E_CHAT_TARGET_OFFLINE,
    E_ROLE_FORBIDDEN,
    E_ROOM_FULL,
)
from server.main import ClassLiveServer

ROOM = "demo-room"
ROOM_B = "room-b"


class RecordingConn:
    def __init__(self, room_id: str | None = ROOM) -> None:
        self.sent: list[dict] = []
        self.student_id = None
        self.session_id = None
        self.role = None
        self.room_id = room_id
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


def make_config(db_path: Path, **server_overrides) -> dict:
    server = {"host": "127.0.0.1", "port": 0}
    server.update(server_overrides.pop("server", {}))
    config = {
        "server": server,
        "timing": {},
        "room": {"room_id": ROOM, "title": "健壮性测试"},
        "storage": {"path": str(db_path)},
        "chat": {"enabled": True},
        "questions": [
            {
                "qid": "Q1",
                "stem": "题",
                "options": ["A", "B"],
                "correct": "A",
                "duration_s": 60,
            }
        ],
    }
    for key, value in server_overrides.items():
        config[key] = value
    return config


def join_msg(student_id: str, role: str = messages.ROLE_STUDENT, room_id: str = ROOM, **extra) -> dict:
    return messages.make(
        messages.JOIN,
        room_id,
        student_id=student_id,
        nickname=student_id,
        role=role,
        token=f"tok-{student_id}",
        client_ver="classlive-test",
        **extra,
    )


class HardeningTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.db_path = Path(self._tmp.name) / "hardening.db"
        self._servers: list[ClassLiveServer] = []

    def tearDown(self) -> None:
        # 必须先关服务端再删目录：SQLite 在 Windows 上会锁住 db 文件
        for server in self._servers:
            server.shutdown()
        self._tmp.cleanup()

    def _server(self, **overrides) -> ClassLiveServer:
        server = ClassLiveServer(make_config(self.db_path, **overrides))
        self._servers.append(server)
        return server

    # ---------------------------------------------------------------- S1
    def test_chat_send_without_to_is_accepted(self):
        """协议表里 `to` 是可选的：缺省必须等价于空串，而不是 1009。"""
        server = self._server()
        teacher = RecordingConn()
        student = RecordingConn()
        server._on_message(join_msg("T01", messages.ROLE_TEACHER), teacher)
        server._on_message(join_msg("S001"), student)
        self.assertIsNone(student.last(messages.ERROR))

        msg = messages.make(
            messages.CHAT_SEND,
            ROOM,
            scope="room",
            text="不带 to 也应该能发",
            client_msg_id="c1",
            mentions=[],
        )
        self.assertNotIn("to", msg)
        server._on_message(msg, student)

        self.assertIsNone(student.last(messages.ERROR), "缺省 to 被错误拒绝")
        seen = teacher.last(messages.CHAT_MESSAGE)
        self.assertIsNotNone(seen)
        self.assertEqual(seen["text"], "不带 to 也应该能发")

    # ---------------------------------------------------------------- G1
    def test_error_room_echoes_request_room(self):
        """未 JOIN 的连接报错时，room_id 应回显请求里的房间，而不是默认房间。"""
        server = self._server(rooms=[{"room_id": ROOM_B, "title": "B 班"}])
        conn = RecordingConn(room_id=None)
        bad = messages.make(  # 故意缺 student_id
            messages.JOIN,
            ROOM_B,
            nickname="x",
            role="student",
            token="t",
            client_ver="v",
        )
        server._on_message(bad, conn)
        err = conn.last(messages.ERROR)
        self.assertIsNotNone(err)
        self.assertEqual(err["code"], E_BAD_REQUEST)
        self.assertEqual(err["room_id"], ROOM_B, "错误回包的 room_id 应跟随请求")

    # ---------------------------------------------------------------- G4
    def test_student_code_is_optional_but_enforced_when_configured(self):
        server = self._server(student={"code": "letmein"})
        denied = RecordingConn()
        server._on_message(join_msg("S001"), denied)
        self.assertEqual(denied.last(messages.ERROR)["code"], E_AUTH_FAILED)

        allowed = RecordingConn()
        server._on_message(join_msg("S002", code="letmein"), allowed)
        self.assertIsNotNone(allowed.last(messages.WELCOME))

    def test_student_code_disabled_by_default(self):
        server = self._server()
        conn = RecordingConn()
        server._on_message(join_msg("S001"), conn)
        self.assertIsNotNone(conn.last(messages.WELCOME))

    # ---------------------------------------------------------------- O1
    def test_max_rooms_rejects_creation(self):
        server = self._server(
            server={"max_rooms": 2},
            rooms=[{"room_id": ROOM_B, "title": "B 班"}],
        )
        teacher = RecordingConn()
        server._on_message(join_msg("T01", messages.ROLE_TEACHER), teacher)
        self.assertIsNone(teacher.last(messages.ERROR))

        server._on_message(messages.make(messages.ROOM_CREATE, "room-c", title="C 班"), teacher)
        err = teacher.last(messages.ERROR)
        self.assertIsNotNone(err, "超过 max_rooms 仍允许建房")
        self.assertEqual(err["code"], E_ROOM_FULL)

    # ---------------------------------------------------------------- F1
    def test_tombstoned_default_room_is_surfaced_not_resurrected(self):
        first = ClassLiveServer(make_config(self.db_path))
        self._servers.append(first)
        self.assertTrue(first.default_room_available)
        first.store.mark_room_deleted(ROOM)  # 同步等待写入，随后用同一 DB 重启

        second = ClassLiveServer(
            make_config(self.db_path, rooms=[{"room_id": ROOM_B, "title": "B 班"}])
        )
        self._servers.append(second)
        self.assertFalse(second.default_room_available, "墓碑房间不应被复活")
        self.assertNotIn(ROOM, second.rooms)
        self.assertIn(ROOM_B, second.rooms, "其它房间必须仍然可用")

        conn = RecordingConn()
        second._on_message(join_msg("S001", room_id=ROOM_B), conn)
        self.assertIsNotNone(conn.last(messages.WELCOME), "现存房间应能正常加入")


class ChatRegressionTest(unittest.TestCase):
    """N1 / N2 / N3 / G2 与历史分页边界的回归测试。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.db_path = Path(self._tmp.name) / "chat-regression.db"
        self._servers: list[ClassLiveServer] = []

    def tearDown(self) -> None:
        for server in self._servers:
            server.shutdown()
        self._tmp.cleanup()

    def _server(self, **overrides) -> ClassLiveServer:
        server = ClassLiveServer(make_config(self.db_path, **overrides))
        self._servers.append(server)
        return server

    @staticmethod
    def _join(server, student_id: str, role: str = messages.ROLE_STUDENT, **extra) -> RecordingConn:
        conn = RecordingConn()
        server._on_message(join_msg(student_id, role, **extra), conn)
        return conn

    @staticmethod
    def _chat(scope: str = "room", text: str = "你好", **extra) -> dict:
        return messages.make(
            messages.CHAT_SEND,
            ROOM,
            scope=scope,
            text=text,
            client_msg_id=f"c-{scope}-{text[:4]}",
            mentions=[],
            **extra,
        )

    # ---------------------------------------------------------------- N1
    def test_private_chat_still_works_while_muted(self):
        server = self._server()
        teacher = self._join(server, "T01", messages.ROLE_TEACHER)
        student = self._join(server, "S001")

        server._on_message(
            messages.make(messages.CHAT_MUTE, ROOM, scope="all", student_id="", muted=True),
            teacher,
        )
        self.assertTrue(student.last(messages.CHAT_STATE)["mute_all"])

        student.sent.clear()
        server._on_message(self._chat("private", "老师我这题不会"), student)
        self.assertIsNone(student.last(messages.ERROR), "禁言不应封私聊")
        self.assertEqual(teacher.last(messages.CHAT_MESSAGE)["text"], "老师我这题不会")

    # ---------------------------------------------------------------- N2
    def test_observer_gets_no_private_and_cannot_chat(self):
        server = self._server(chat={"enabled": True, "extra_teacher_ids": ["T02"]})
        teacher = self._join(server, "T01", messages.ROLE_TEACHER)
        observer = self._join(server, "T02", messages.ROLE_TEACHER)
        student = self._join(server, "S001")

        server._on_message(self._chat("private", "只给主讲老师看"), student)
        self.assertIsNotNone(teacher.last(messages.CHAT_MESSAGE))
        self.assertIsNone(observer.last(messages.CHAT_MESSAGE), "观测台收到了学生私聊")

        observer.sent.clear()
        server._on_message(self._chat("room", "我是观测台"), observer)
        self.assertEqual(observer.last(messages.ERROR)["code"], E_ROLE_FORBIDDEN)
        server._on_message(
            messages.make(messages.CHAT_MUTE, ROOM, scope="all", student_id="", muted=True),
            observer,
        )
        self.assertEqual(observer.last(messages.ERROR)["code"], E_ROLE_FORBIDDEN)

    # ---------------------------------------------------------------- N3
    def test_private_without_teacher_returns_offline_and_does_not_persist(self):
        server = self._server()
        student = self._join(server, "S001")

        server._on_message(self._chat("private", "有人吗"), student)
        err = student.last(messages.ERROR)
        self.assertIsNotNone(err)
        self.assertEqual(err["code"], E_CHAT_TARGET_OFFLINE)
        self.assertEqual(server.store.load_chat_recent(ROOM, limit=10), [], "未送达的消息不应落库")

    # ---------------------------------------------------------------- G2
    def test_configured_max_chars_is_enforced(self):
        server = self._server(chat={"enabled": True, "max_chars": 10})
        student = self._join(server, "S001")

        server._on_message(self._chat("room", "abcdefghijk"), student)
        self.assertEqual(student.last(messages.ERROR)["code"], E_BAD_REQUEST)

        student.sent.clear()
        server._on_message(self._chat("room", "abcdefghij"), student)
        self.assertIsNone(student.last(messages.ERROR))
        self.assertIsNotNone(student.last(messages.CHAT_MESSAGE))

    # ---------------------------------------------------------- has_more
    def test_history_has_more_has_no_false_positive_at_limit(self):
        server = self._server()
        student = self._join(server, "S001")
        for index in range(3):
            server._on_message(self._chat("room", f"m{index}"), student)

        student.sent.clear()
        server._on_message(
            messages.make(messages.CHAT_HISTORY, ROOM, scope="room", peer_id="", limit=3), student
        )
        self.assertFalse(student.last(messages.CHAT_HISTORY_RESULT)["has_more"], "恰好 3 条却报还有更多")

        server._on_message(self._chat("room", "m3"), student)
        student.sent.clear()
        server._on_message(
            messages.make(messages.CHAT_HISTORY, ROOM, scope="room", peer_id="", limit=3), student
        )
        self.assertTrue(student.last(messages.CHAT_HISTORY_RESULT)["has_more"])

    # ---------------------------------------------------------------- G1
    def test_zero_room_state_still_starts(self):
        """默认房间被删后只剩「零房间」是 v1.19 的合法状态：不重建，但不能起不来。"""
        first = ClassLiveServer(make_config(self.db_path))
        self._servers.append(first)
        first.store.mark_room_deleted(ROOM)

        second = ClassLiveServer(make_config(self.db_path))
        self._servers.append(second)
        self.assertEqual(second.rooms, {}, "零房间状态不应复活被删房间")
        self.assertFalse(second.default_room_available)

        lobby = RecordingConn(room_id=None)
        second._on_message(messages.make(messages.ROOM_LIST, ROOM), lobby)
        self.assertIsNotNone(lobby.last(messages.ROOM_LIST_RESULT), "零房间时大厅仍要可用")


if __name__ == "__main__":
    unittest.main()
