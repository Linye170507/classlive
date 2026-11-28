"""B7 验收：`events` 审计表（W5 方案 §2.4）。

5 条：5 类事件各落一条；重复提交只记 submit_dup；审计失败不影响 ACK；
q_close 在回填之后；事件数与业务请求数守恒。
"""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from protocol import messages
from server.main import ClassLiveServer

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


class EventsTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "test.db"
        config = {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": ROOM, "title": "审计测试房间"},
            "storage": {"path": str(self.db_path)},
            "questions": [
                {
                    "qid": "Q1",
                    "stem": "审计题 Q1",
                    "options": ["A 选项", "B 选项", "C 选项", "D 选项"],
                    "correct": "A",
                    "duration_s": 60,
                }
            ],
        }
        self.server = ClassLiveServer(config)
        self.teacher_conn = RecordingConn()
        self.teacher = SimpleNamespace(
            role=messages.ROLE_TEACHER, student_id="T01", conn=self.teacher_conn
        )

    def tearDown(self):
        self.server.shutdown()
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    def _flush_store(self) -> None:
        """`_run` 与审计写共用同一 FIFO 队列：一次同步读即保证此前事件已落盘。"""
        self.server.store._run("SELECT 1", (), fetch=True)

    def _events(self) -> list[tuple]:
        self._flush_store()
        conn = sqlite3.connect(self.db_path)
        try:
            return conn.execute(
                "SELECT id, kind, qid, student_id, detail FROM events WHERE room_id = ? ORDER BY id",
                (ROOM,),
            ).fetchall()
        finally:
            conn.close()

    def _join(self, student_id: str, token: str = "tok") -> RecordingConn:
        conn = RecordingConn()
        self.server._on_join(
            messages.make(
                messages.JOIN,
                ROOM,
                student_id=student_id,
                nickname=f"学生{student_id}",
                role=messages.ROLE_STUDENT,
                client_ver="classlive-1.2",
                token=token,
            ),
            conn,
        )
        return conn

    def _start(self, qid: str = "Q1") -> None:
        self.server._on_q_start(messages.make(messages.Q_START, ROOM, qid=qid), self.teacher)

    def _submit(self, student_id: str, answer, *, nonce="n") -> dict:
        session = SimpleNamespace(role=messages.ROLE_STUDENT, student_id=student_id, conn=RecordingConn())
        self.server._on_submit(
            messages.make(
                messages.SUBMIT,
                ROOM,
                qid="Q1",
                answer=answer,
                nonce=nonce,
                local_ts=messages.now_ts(),
            ),
            session,
        )
        return session.conn.sent[-1]

    def _close(self, qid: str = "Q1") -> None:
        self.server._on_q_close(messages.make(messages.Q_CLOSE, ROOM, qid=qid), self.teacher)

    def _raw_execute(self, sql: str) -> None:
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(sql)
            conn.commit()
        finally:
            conn.close()

    # ------------------------------------------------------------------ 1 五类各一条
    def test_all_five_kinds_are_written(self):
        self._join("S001")
        self._start()
        self._submit("S001", "A")
        self._submit("S001", "B", nonce="dup")
        self._close()

        rows = self._events()
        kinds = [row[1] for row in rows]
        self.assertEqual(kinds, ["join", "q_start", "submit", "submit_dup", "q_close"])
        details = {row[1]: row[4] for row in rows}
        self.assertIn("session_id", details["join"])
        self.assertIn("qtype", details["q_start"])
        self.assertEqual(details["submit"], '{"seq":1,"is_correct":true,"shape":"str"}')
        self.assertIn("first_submit_ts", details["submit_dup"])
        self.assertIn('"reason":"manual"', details["q_close"])

    # ------------------------------------------------------------------ 2 重复只记 dup
    def test_duplicate_submit_records_only_submit_dup(self):
        self._start()
        self._submit("S001", "A")
        self._submit("S001", "B", nonce="dup")

        kinds = [row[1] for row in self._events() if row[1].startswith("submit")]
        self.assertEqual(kinds, ["submit", "submit_dup"], "重复提交只能记 submit_dup，不得再记 submit")

    # ------------------------------------------------------------------ 3 审计失败不影响 ACK
    def test_audit_failure_does_not_break_ack(self):
        self._start()
        self._raw_execute("DROP TABLE events")  # 让审计写必然失败

        ack = self._submit("S001", "A")
        self.assertEqual(ack["type"], messages.SUBMIT_ACK, "审计失败不得影响业务回包")
        self.assertEqual(self.server.stats.snapshot("Q1")["submitted"], 1)
        conn = sqlite3.connect(self.db_path)
        try:
            rows = conn.execute(
                "SELECT COUNT(*) FROM submissions WHERE room_id = ? AND qid = 'Q1'", (ROOM,)
            ).fetchall()
        finally:
            conn.close()
        self.assertEqual(rows[0][0], 1)

    # ------------------------------------------------------------------ 4 q_close 在回填后
    def test_q_close_is_logged_after_backfill(self):
        self._start()
        self._submit("S001", "B")  # 错误答案，正确为 A
        self._close()

        rows = self._events()
        ids = {row[1]: row[0] for row in rows}
        self.assertGreater(ids["q_close"], ids["submit"], "q_close 必须晚于 submit 写入")
        detail = next(row[4] for row in rows if row[1] == "q_close")
        self.assertIn('"submitted":1', detail)
        self.assertIn('"correct_count":0', detail)

        conn = sqlite3.connect(self.db_path)
        try:
            flags = conn.execute(
                "SELECT is_correct FROM submissions WHERE room_id = ? AND qid = 'Q1'", (ROOM,)
            ).fetchall()
        finally:
            conn.close()
        self.assertEqual(flags, [(0,)], "q_close 落审计时 is_correct 必须已回填")

    # ------------------------------------------------------------------ 5 守恒
    def test_event_count_matches_request_count(self):
        self._join("S001")
        self._join("S002")
        self._start()
        self._submit("S001", "A")
        self._submit("S002", "B")
        self._submit("S001", "C", nonce="dup")
        self._close()

        rows = self._events()
        counts: dict[str, int] = {}
        for row in rows:
            counts[row[1]] = counts.get(row[1], 0) + 1
        self.assertEqual(
            counts,
            {"join": 2, "q_start": 1, "submit": 2, "submit_dup": 1, "q_close": 1},
        )
        self.assertEqual(len(rows), 7, "事件总数必须等于业务请求数（2 JOIN + 1 START + 3 SUBMIT + 1 CLOSE）")


if __name__ == "__main__":
    unittest.main()
