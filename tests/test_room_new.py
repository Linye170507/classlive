"""新建课堂（另开新房间）的服务端行为：老师换房、旧房间与学生原样保留。"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from protocol import messages
from server.main import ClassLiveServer

ROOM = "demo-room"


class RecordingConn:
    def __init__(self) -> None:
        self.sent: list[dict] = []
        self.student_id: str | None = None
        self.session_id: str | None = None
        self.role: str | None = None
        self.room_id: str | None = None

    def send(self, msg: dict) -> bool:
        self.sent.append(msg)
        return True

    def close(self) -> None:
        pass

    def types(self) -> list[str]:
        return [str(item.get("type")) for item in self.sent]


class RoomNewTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        config = {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": ROOM, "title": "新建课堂测试房间"},
            "storage": {"path": str(Path(self._tmp.name) / "test.db")},
            "questions": [
                {
                    "qid": "Q1",
                    "stem": "测试题 Q1",
                    "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
                    "correct": "A",
                    "duration_s": 60,
                },
                {
                    "qid": "Q2",
                    "stem": "测试题 Q2",
                    "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
                    "correct": "B",
                    "duration_s": 60,
                },
            ],
        }
        self.server = ClassLiveServer(config)
        ctx = self.server.rooms[ROOM]
        self.student_conn = RecordingConn()
        self.student_conn.room_id = ROOM
        self.teacher_conn = RecordingConn()
        self.teacher_conn.room_id = ROOM
        ctx.registry.bind("S001", "token-s", self.student_conn, nickname="小明")
        ctx.registry.bind("T01", "token-t", self.teacher_conn, role=messages.ROLE_TEACHER)
        self.teacher = SimpleNamespace(
            role=messages.ROLE_TEACHER, student_id="T01", conn=self.teacher_conn
        )

    def tearDown(self) -> None:
        self.server.shutdown()
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _make(msg_type: str, **fields) -> dict:
        return messages.make(msg_type, ROOM, **fields)

    def _room_new(self) -> dict:
        self.teacher_conn.sent.clear()
        self.student_conn.sent.clear()
        self.server._on_room_new(self._make(messages.ROOM_NEW), self.teacher)
        created = [m for m in self.teacher_conn.sent if m.get("type") == messages.ROOM_CREATED]
        self.assertEqual(len(created), 1, f"教师端没有收到 ROOM_CREATED: {self.teacher_conn.types()}")
        return created[0]

    # ------------------------------------------------------------------ 行为
    def test_new_class_opens_a_separate_room(self):
        """新建课堂 = 新房间：教师收到 ROOM_CREATED，旧房间号不被复用。"""
        created = self._room_new()
        new_room = str(created["room_id"])
        self.assertNotEqual(new_room, ROOM)
        self.assertTrue(new_room.startswith(ROOM))
        self.assertEqual(created.get("previous_room_id"), ROOM)
        self.assertIn(new_room, self.server.rooms, "新房间没有建立")
        self.assertNotIn(
            messages.ROOM_RESET, self.teacher_conn.types(), "教师端不应再收到房间重置"
        )

    def test_old_room_students_are_notified_but_stay_online(self):
        """旧房间的学生只收到提醒，会话与在线人数原样保留。"""
        created = self._room_new()
        new_room = str(created["room_id"])

        resets = [m for m in self.student_conn.sent if m.get("type") == messages.ROOM_RESET]
        self.assertEqual(len(resets), 1, f"学生没有收到提醒: {self.student_conn.types()}")
        notice = resets[0]
        self.assertTrue(notice.get("new_room"))
        self.assertEqual(notice.get("next_room_id"), new_room)
        self.assertTrue(str(notice.get("next_room_title") or ""))
        self.assertEqual(notice.get("room_id"), ROOM, "提醒应属于学生所在的旧房间")

        old_ctx = self.server.rooms[ROOM]
        self.assertIsNotNone(old_ctx.registry.get("S001"), "旧房间的学生被移出了")
        self.assertEqual(old_ctx.registry.online_count(), 1, "旧房间在线人数不应归零")
        self.assertEqual(self.student_conn.sent[0].get("room_id"), ROOM)

    def test_new_room_copies_question_bank_and_starts_fresh(self):
        """新房间复制题库、全部回到 DRAFT，且与旧房间互相隔离。"""
        # 旧房间先发一题（未收卷时不允许新建课堂）
        self.server._on_q_start(self._make(messages.Q_START, qid="Q1"), self.teacher)
        created = None
        with self.assertRaises(Exception):
            # 仍有 LIVE 题：必须被拒绝
            self.server._on_room_new(self._make(messages.ROOM_NEW), self.teacher)
        self.assertIsNone(created)

        self.server._on_q_close(self._make(messages.Q_CLOSE, qid="Q1"), self.teacher)
        created = self._room_new()
        new_room = str(created["room_id"])

        new_ctx = self.server.rooms[new_room]
        self.assertEqual(
            sorted(q.qid for q in new_ctx.room.all_questions()), ["Q1", "Q2"], "题库没有复制"
        )
        self.assertTrue(
            all(q.state == "DRAFT" for q in new_ctx.room.all_questions()), "新房间题目应全部回到 DRAFT"
        )
        # 旧房间保留自己的进度：Q1 仍是 CLOSED
        self.assertEqual(self.server.rooms[ROOM].room.get("Q1").state, "CLOSED")

        # 新房间发题不会发给旧房间的学生
        self.student_conn.sent.clear()
        teacher_new = RecordingConn()
        teacher_new.room_id = new_room
        new_ctx.registry.bind("T01", "token-t", teacher_new, role=messages.ROLE_TEACHER)
        self.server._on_q_start(
            messages.make(messages.Q_START, new_room, qid="Q1"),
            SimpleNamespace(role=messages.ROLE_TEACHER, student_id="T01", conn=teacher_new),
        )
        self.assertNotIn(messages.Q_STARTED, self.student_conn.types(), "新房间的题串到了旧房间")


if __name__ == "__main__":
    unittest.main()
