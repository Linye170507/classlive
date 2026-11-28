"""v1.19：房间里有没有老师在线——WELCOME 首屏状态 + 学生版 STATS 推送。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from protocol import messages
from server.main import ClassLiveServer

ROOM = "demo-room"


class RecordingConn:
    def __init__(self, room_id: str = ROOM) -> None:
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


def _join_msg(student_id: str, role: str = messages.ROLE_STUDENT) -> dict:
    return messages.make(
        messages.JOIN,
        ROOM,
        student_id=student_id,
        nickname=student_id,
        role=role,
        token=f"tok-{student_id}",
        client_ver="classlive-test",
    )


class TeacherPresenceTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        config = {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": ROOM, "title": "内置房间"},
            "storage": {"path": str(Path(self._tmp.name) / "test.db")},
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
        self.server = ClassLiveServer(config)
        self.ctx = self.server.rooms[ROOM]

    def tearDown(self) -> None:
        self.server.shutdown()
        self._tmp.cleanup()

    def _join(self, conn: RecordingConn, student_id: str, role: str = messages.ROLE_STUDENT):
        conn.room_id = ROOM
        self.server._on_join(_join_msg(student_id, role), conn)

    def test_teacher_online_flag_reflects_registry(self):
        self.assertFalse(self.server._teacher_online(self.ctx), "没有老师时应判为不在线")

        teacher_conn = RecordingConn()
        teacher_conn.student_id = "T01"
        teacher_conn.role = messages.ROLE_TEACHER
        self.ctx.registry.bind(
            "T01", "tok-T", teacher_conn, role=messages.ROLE_TEACHER, nickname="张老师"
        )
        self.assertTrue(self.server._teacher_online(self.ctx), "老师已 JOIN，应判为在线")

        self.ctx.registry.remove_conn(teacher_conn)
        self.assertFalse(self.server._teacher_online(self.ctx), "老师断开后应判为不在线")

    def test_welcome_carries_teacher_online(self):
        """学生 JOIN 时即使老师不在，WELCOME 也要带上 teacher_online=false。"""
        student_conn = RecordingConn()
        self._join(student_conn, "S001")

        welcome = student_conn.last(messages.WELCOME)
        self.assertIsNotNone(welcome, f"没有收到 WELCOME: {student_conn.sent}")
        self.assertIs(welcome["teacher_online"], False)

    def test_presence_push_goes_to_students_only(self):
        """学生版 STATS 只发给学生，且带 teacher_online 与在线人数。"""
        student_conn = RecordingConn()
        self._join(student_conn, "S001")
        teacher_conn = RecordingConn()
        teacher_conn.student_id = "T01"
        teacher_conn.role = messages.ROLE_TEACHER
        self.ctx.registry.bind(
            "T01", "tok-T", teacher_conn, role=messages.ROLE_TEACHER, nickname="张老师"
        )
        student_conn.sent.clear()
        teacher_conn.sent.clear()

        self.server._broadcast_presence(self.ctx)

        pushed = student_conn.last(messages.STATS)
        self.assertIsNotNone(pushed, "学生没有收到在线状态推送")
        self.assertIs(pushed["teacher_online"], True)
        self.assertEqual(pushed["online"], 1)
        self.assertIsNone(teacher_conn.last(messages.STATS), "状态帧不应推给教师端")

    def test_teacher_join_pushes_presence(self):
        """老师上线后，房间里的学生立刻收到 teacher_online=true。"""
        student_conn = RecordingConn()
        self._join(student_conn, "S001")
        student_conn.sent.clear()

        teacher_conn = RecordingConn()
        self._join(teacher_conn, "T01", messages.ROLE_TEACHER)

        pushed = student_conn.last(messages.STATS)
        self.assertIsNotNone(pushed, "老师上线没有推送在线状态")
        self.assertIs(pushed["teacher_online"], True)


if __name__ == "__main__":
    unittest.main()
