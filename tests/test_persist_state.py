"""B4 验收：状态落库写路径——发题/收卷后 DB 中的 rooms/questions 与内存状态一致。"""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from protocol import messages
from server.main import ClassLiveServer
from server.room import Q_CLOSED, Q_DRAFT, Q_LIVE, ROOM_ACTIVE, ROOM_CLOSED, ROOM_IDLE

ROOM = "demo-room"


class RecordingConn:
    def __init__(self):
        self.sent: list[dict] = []
        self.student_id = None
        self.session_id = None
        self.role = None

    def send(self, msg: dict) -> bool:
        self.sent.append(msg)
        return True

    def close(self) -> None:
        pass


class PersistStateTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "test.db"
        config = {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": ROOM, "title": "落库测试房间"},
            "storage": {"path": str(self.db_path)},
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
        self.conn = RecordingConn()
        self.teacher = SimpleNamespace(role=messages.ROLE_TEACHER, student_id="T01", conn=self.conn)

    def tearDown(self):
        self.server.shutdown()
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    def _query(self, sql: str, params: tuple = ()) -> list[tuple]:
        conn = sqlite3.connect(self.db_path)
        try:
            return conn.execute(sql, params).fetchall()
        finally:
            conn.close()

    def _question_row(self, qid: str) -> tuple | None:
        rows = self._query(
            "SELECT state, started_at, closed_at, stem, correct FROM questions "
            "WHERE room_id = ? AND qid = ?",
            (ROOM, qid),
        )
        return rows[0] if rows else None

    def _room_row(self) -> tuple | None:
        rows = self._query("SELECT state, title FROM rooms WHERE room_id = ?", (ROOM,))
        return rows[0] if rows else None

    def _start(self, qid: str = "Q1") -> None:
        self.server._on_q_start(messages.make(messages.Q_START, ROOM, qid=qid), self.teacher)

    def _close(self, qid: str = "Q1") -> None:
        self.server._on_q_close(messages.make(messages.Q_CLOSE, ROOM, qid=qid), self.teacher)

    # ------------------------------------------------------------------ 题目状态
    def test_question_state_live_then_closed(self):
        """发题落 LIVE，收卷落 CLOSED，且 closed_at 不早于 started_at。"""
        self._start("Q1")
        row = self._question_row("Q1")
        self.assertIsNotNone(row, "发题后 questions 表应有 Q1")
        state, started_at, closed_at, stem, correct = row
        self.assertEqual(state, Q_LIVE)
        self.assertEqual(stem, "测试题 Q1")
        self.assertEqual(correct, "A")
        self.assertIsNotNone(started_at)
        self.assertIsNone(closed_at)

        self._close("Q1")
        state, started_at, closed_at, _, _ = self._question_row("Q1")
        self.assertEqual(state, Q_CLOSED)
        self.assertIsNotNone(closed_at)
        self.assertGreaterEqual(closed_at, started_at)

    def test_room_state_active_then_idle(self):
        """发题落 ACTIVE；收卷后仍有 DRAFT（Q2）→ IDLE。"""
        self._start("Q1")
        self.assertEqual(self._room_row()[0], ROOM_ACTIVE)
        self.assertEqual(self.server.room.state, ROOM_ACTIVE)

        self._close("Q1")
        self.assertEqual(self._room_row()[0], ROOM_IDLE)
        self.assertEqual(self._room_row()[1], "落库测试房间")

    def test_room_state_closed_after_last_question(self):
        """两题都收卷（Q2 直接从 DRAFT 收卷不允许，故按顺序发/收）→ 房间终态 CLOSED。"""
        self._start("Q1")
        self._close("Q1")
        self._start("Q2")
        self.assertEqual(self._room_row()[0], ROOM_ACTIVE)
        self._close("Q2")

        self.assertEqual(self.server.room.state, ROOM_CLOSED)
        self.assertEqual(self._room_row()[0], ROOM_CLOSED)
        self.assertEqual(self._question_row("Q2")[0], Q_CLOSED)

    def test_question_content_survives_repeated_state_writes(self):
        """冲突更新只改状态与时间戳，不会用缺省参数覆盖已有题干/答案。"""
        self._start("Q1")
        self._close("Q1")
        row = self._question_row("Q1")
        self.assertEqual(row[3], "测试题 Q1")
        self.assertEqual(row[4], "A")
        self.assertEqual(self.server.room.get("Q2").state, Q_DRAFT)

    # ------------------------------------------------------------------ 学生写入
    def test_join_writes_student_row(self):
        """首次 JOIN 落一条 students；重连同 token 更新 last_seen 而不新增行。"""
        self.server._on_join(
            messages.make(
                messages.JOIN,
                ROOM,
                student_id="S001",
                nickname="学生一",
                role=messages.ROLE_STUDENT,
                client_ver="1.1",
                token="tok-1",
            ),
            self.conn,
        )
        rows = self._query(
            "SELECT nickname, first_seen, last_seen FROM students WHERE room_id = ? AND student_id = ?",
            (ROOM, "S001"),
        )
        self.assertEqual(len(rows), 1)
        nickname, first_seen, last_seen = rows[0]
        self.assertEqual(nickname, "学生一")
        self.assertLessEqual(first_seen, last_seen)

        # 同 token 再次 JOIN（模拟重连）→ 仍只有一行
        self.server._on_join(
            messages.make(
                messages.JOIN,
                ROOM,
                student_id="S001",
                nickname="学生一",
                role=messages.ROLE_STUDENT,
                client_ver="1.1",
                token="tok-1",
            ),
            self.conn,
        )
        self.assertEqual(
            len(self._query("SELECT student_id FROM students WHERE room_id = ?", (ROOM,))), 1
        )
        self.assertGreaterEqual(
            self._query(
                "SELECT last_seen FROM students WHERE room_id = ? AND student_id = ?", (ROOM, "S001")
            )[0][0],
            last_seen,
        )


if __name__ == "__main__":
    unittest.main()
