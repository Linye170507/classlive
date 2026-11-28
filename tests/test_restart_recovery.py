"""B5 验收：服务端重启恢复（W5 方案 §2.3）。

8 条：空库 DRAFT/seq=1；计数与 seq 续号；RESYNC 查到 my_submission；
LIVE 未过期恢复；LIVE 过期转 CLOSED 且回填；重启后重复提交 DUP；
孤儿题不实例化；max_seq 单调。
"""

from __future__ import annotations

import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace

from protocol import messages
from protocol.errors import ProtocolError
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


class RestartRecoveryTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "test.db"
        self.servers: list[ClassLiveServer] = []

    def tearDown(self):
        for server in self.servers:
            server.shutdown()
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    def _config(self, duration_s: int = 60) -> dict:
        return {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": ROOM, "title": "恢复测试房间"},
            "storage": {"path": str(self.db_path)},
            "questions": [
                {
                    "qid": "Q1",
                    "stem": "恢复题 Q1",
                    "options": ["A 选项", "B 选项", "C 选项", "D 选项"],
                    "correct": "A",
                    "duration_s": duration_s,
                },
                {
                    "qid": "Q2",
                    "stem": "恢复题 Q2",
                    "options": ["A 选项", "B 选项"],
                    "correct": "B",
                    "duration_s": 60,
                },
            ],
        }

    def _new_server(self, duration_s: int = 60) -> ClassLiveServer:
        server = ClassLiveServer(self._config(duration_s))
        self.servers.append(server)
        return server

    def _restart(self, server: ClassLiveServer, duration_s: int = 60) -> ClassLiveServer:
        server.shutdown()
        self.servers.remove(server)
        return self._new_server(duration_s)

    @staticmethod
    def _teacher(conn: RecordingConn) -> SimpleNamespace:
        return SimpleNamespace(role=messages.ROLE_TEACHER, student_id="T01", conn=conn)

    @staticmethod
    def _student(student_id: str) -> SimpleNamespace:
        return SimpleNamespace(role=messages.ROLE_STUDENT, student_id=student_id, conn=RecordingConn())

    def _start(self, server: ClassLiveServer, qid: str = "Q1") -> None:
        server._on_q_start(
            messages.make(messages.Q_START, ROOM, qid=qid), self._teacher(RecordingConn())
        )

    def _close(self, server: ClassLiveServer, qid: str = "Q1") -> None:
        server._on_q_close(
            messages.make(messages.Q_CLOSE, ROOM, qid=qid), self._teacher(RecordingConn())
        )

    def _submit(self, server: ClassLiveServer, student_id: str, answer, *, qid="Q1", nonce="n"):
        session = self._student(student_id)
        server._on_submit(
            messages.make(
                messages.SUBMIT,
                ROOM,
                qid=qid,
                answer=answer,
                nonce=nonce,
                local_ts=messages.now_ts(),
            ),
            session,
        )
        return session.conn.sent

    def _query(self, sql: str, params: tuple = ()) -> list[tuple]:
        conn = sqlite3.connect(self.db_path)
        try:
            return conn.execute(sql, params).fetchall()
        finally:
            conn.close()

    def _execute(self, sql: str, params: tuple = ()) -> None:
        conn = sqlite3.connect(self.db_path)
        try:
            conn.execute(sql, params)
            conn.commit()
        finally:
            conn.close()

    # ------------------------------------------------------------------ 1 空库
    def test_empty_db_starts_draft_and_seq_one(self):
        server = self._new_server()
        self.assertEqual(server.room.state, ROOM_IDLE)
        self.assertEqual({q.qid: q.state for q in server.room.all_questions()}, {"Q1": Q_DRAFT, "Q2": Q_DRAFT})
        self.assertEqual(next(server._seq), 1)
        self.assertEqual(server._last_qid, "")
        self.assertEqual(server.store.max_seq(), 0)

    # ------------------------------------------------------------------ 2 计数 + seq
    def test_restart_restores_counts_and_continues_seq(self):
        server = self._new_server()
        self._start(server)
        self._submit(server, "S001", "A")
        self._submit(server, "S002", "B")
        self.assertEqual(server.store.max_seq(), 2)

        server = self._restart(server)
        snap = server.stats.snapshot("Q1")
        self.assertEqual(snap["submitted"], 2)
        self.assertEqual(snap["counts"]["A"], 1)
        self.assertEqual(snap["counts"]["B"], 1)
        self.assertEqual(snap["correct_count"], 1)
        self.assertEqual(next(server._seq), 3)

    # ------------------------------------------------------------------ 3 RESYNC
    def test_restart_resync_returns_my_submission(self):
        server = self._new_server()
        self._start(server)
        self._submit(server, "S001", "A")
        self._close(server)

        server = self._restart(server)
        session = self._student("S001")
        server._on_resync(messages.make(messages.RESYNC, ROOM, qid=""), session)
        state = session.conn.sent[-1]
        self.assertEqual(state["type"], messages.RESYNC_STATE)
        self.assertIsNotNone(state["my_submission"], "重启后 RESYNC 应命中 DB 中的提交")
        self.assertEqual(state["my_submission"]["answer"], "A")
        self.assertIsNone(state["deadline_ts"], "已收卷题不应有 deadline")

    # ------------------------------------------------------------------ 4 LIVE 未过期
    def test_live_question_restored_when_not_expired(self):
        server = self._new_server(duration_s=60)
        self._start(server)
        started_at = server.room.get("Q1").started_at
        deadline = server.room.get("Q1").deadline_ts

        server = self._restart(server, duration_s=60)
        question = server.room.get("Q1")
        self.assertEqual(question.state, Q_LIVE)
        self.assertEqual(question.started_at, started_at)
        self.assertEqual(question.deadline_ts, deadline)
        self.assertEqual(server.room.state, ROOM_ACTIVE)
        self.assertEqual(server._last_qid, "Q1")

    # ------------------------------------------------------------------ 5 LIVE 过期
    def test_expired_live_becomes_closed_and_backfilled(self):
        server = self._new_server(duration_s=1)
        self._start(server)
        self._submit(server, "S001", "A")
        # 把判分置空，证明恢复走的是 `_finish_question` 的批量回填
        self._execute(
            "UPDATE submissions SET is_correct = NULL WHERE room_id = ? AND qid = ?", (ROOM, "Q1")
        )
        time.sleep(1.2)  # 服务端未启动 serve_forever，定时器不会自动收卷；等 deadline 过期后再重启

        server = self._restart(server, duration_s=1)
        self.assertEqual(server.room.get("Q1").state, Q_CLOSED)
        self.assertIsNotNone(server.room.get("Q1").closed_at)
        rows = self._query(
            "SELECT state, closed_at, is_correct FROM submissions s "
            "JOIN questions q ON q.room_id = s.room_id AND q.qid = s.qid "
            "WHERE s.room_id = ? AND s.qid = ?",
            (ROOM, "Q1"),
        )
        self.assertTrue(rows)
        state, closed_at, is_correct = rows[0]
        self.assertEqual(state, Q_CLOSED)
        self.assertIsNotNone(closed_at)
        self.assertEqual(is_correct, 1, "过期 LIVE 收卷后必须回填 is_correct")
        self.assertEqual(
            server.stats.snapshot("Q1")["correct_count"],
            1,
            "恢复后内存 correct_count 须与 DB 回填一致",
        )

    # ------------------------------------------------------------------ 6 重复提交
    def test_restart_duplicate_submit_returns_dup(self):
        server = self._new_server(duration_s=60)
        self._start(server)
        self._submit(server, "S001", "A")
        server = self._restart(server, duration_s=60)

        sent = self._submit(server, "S001", "B", nonce="n-dup")
        self.assertEqual(sent[-1]["type"], messages.SUBMIT_DUP)
        rows = self._query(
            "SELECT COUNT(*) FROM submissions WHERE room_id = ? AND qid = ? AND student_id = ?",
            (ROOM, "Q1", "S001"),
        )
        self.assertEqual(rows[0][0], 1, "重启后重复提交不得新增行")
        self.assertEqual(server.stats.snapshot("Q1")["submitted"], 1)

    # ------------------------------------------------------------------ 7 孤儿题
    def test_orphan_question_is_not_instantiated(self):
        self._new_server()  # 建表后立即关掉，准备直接写历史孤儿行
        self._execute(
            "INSERT INTO questions "
            "(room_id, qid, stem, options_json, correct, duration_s, state, started_at, closed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (ROOM, "QX", "历史孤儿题", '["A","B"]', "A", 60, Q_CLOSED, 1, 2),
        )
        with self.assertLogs("classlive.server", level="WARNING") as logs:
            server = self._new_server()
        self.assertEqual(len(logs.records), 1)
        self.assertIn("RESTORE_ORPHAN", logs.records[0].getMessage())

        with self.assertRaises(ProtocolError):
            server.room.get("QX")
        self.assertEqual(
            {q.qid for q in server.room.all_questions()}, {"Q1", "Q2"}, "孤儿题不得实例化"
        )
        # 原始行仍保留在库中，供 CSV 导出
        self.assertEqual(len(self._query("SELECT qid FROM questions WHERE qid = 'QX'")), 1)

    # ------------------------------------------------------------------ 8 max_seq 单调
    def test_max_seq_is_monotonic_across_restart(self):
        server = self._new_server()
        self._start(server)
        self._submit(server, "S001", "A")
        self._submit(server, "S002", "B")
        self.assertEqual(server.store.max_seq(), 2)

        server = self._restart(server)
        self.assertEqual(server.store.max_seq(), 2)
        self._submit(server, "S003", "C")
        seqs = [row[0] for row in self._query("SELECT seq FROM submissions WHERE room_id = ? ORDER BY seq", (ROOM,))]
        self.assertEqual(seqs, [1, 2, 3], "重启后 seq 必须续号，不得跳回")
        self.assertEqual(server.store.max_seq(), 3)


if __name__ == "__main__":
    unittest.main()
