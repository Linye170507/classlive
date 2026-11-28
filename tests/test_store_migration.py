"""B8 验收：旧库平滑升级与答案序列化往返。

三条硬要求（方案 §2.5）：
1. 旧库（`submissions` 无 `is_correct` 列）启动后自动补列，历史行仍可读；
2. 迁移幂等——同一库再次启动不报错、不重复加列；
3. `answer` 序列化/反序列化双向一致（multi → JSON 数组，single/fill → 原文）。
"""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from server.store import Store, _decode_answer, encode_answer

ROOM = "demo-room"

OLD_SCHEMA = """
CREATE TABLE rooms (
    room_id     TEXT PRIMARY KEY,
    title       TEXT NOT NULL,
    state       TEXT NOT NULL,
    created_at  INTEGER NOT NULL
);
CREATE TABLE questions (
    room_id      TEXT NOT NULL,
    qid          TEXT NOT NULL,
    stem         TEXT NOT NULL,
    options_json TEXT NOT NULL,
    correct      TEXT NOT NULL,
    duration_s   INTEGER NOT NULL,
    state        TEXT NOT NULL,
    started_at   INTEGER,
    closed_at    INTEGER,
    PRIMARY KEY (room_id, qid)
);
CREATE TABLE submissions (
    room_id    TEXT NOT NULL,
    qid        TEXT NOT NULL,
    student_id TEXT NOT NULL,
    answer     TEXT NOT NULL,
    nonce      TEXT NOT NULL,
    submit_ts  INTEGER NOT NULL,
    seq        INTEGER NOT NULL,
    UNIQUE (room_id, qid, student_id)
);
CREATE TABLE students (
    room_id    TEXT NOT NULL,
    student_id TEXT NOT NULL,
    nickname   TEXT NOT NULL,
    first_seen INTEGER NOT NULL,
    last_seen  INTEGER NOT NULL,
    PRIMARY KEY (room_id, student_id)
);
"""


class StoreMigrationTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "legacy.db"

    def tearDown(self):
        self._tmp.cleanup()

    def _make_legacy_db(self) -> None:
        conn = sqlite3.connect(self.db_path)
        try:
            conn.executescript(OLD_SCHEMA)
            conn.execute(
                "INSERT INTO submissions (room_id, qid, student_id, answer, nonce, submit_ts, seq) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (ROOM, "Q1", "S01", "A", "n1", 1000, 1),
            )
            conn.commit()
        finally:
            conn.close()

    def test_legacy_db_gets_is_correct_column(self):
        self._make_legacy_db()
        store = Store(self.db_path)
        try:
            conn = sqlite3.connect(self.db_path)
            try:
                columns = {row[1] for row in conn.execute("PRAGMA table_info(submissions)")}
            finally:
                conn.close()
            self.assertIn("is_correct", columns)
            # 历史行仍可读，未判分时为 NULL
            self.assertEqual(store.count_submissions(ROOM, "Q1"), 1)
            self.assertEqual(store.correct_sum(ROOM, "Q1"), 0)
            self.assertEqual(store.get_submission(ROOM, "Q1", "S01")["answer"], "A")
        finally:
            store.close()

    def test_migration_is_idempotent(self):
        self._make_legacy_db()
        first = Store(self.db_path)
        first.close()
        second = Store(self.db_path)
        try:
            self.assertEqual(second.count_submissions(ROOM, "Q1"), 1)
        finally:
            second.close()

    def test_backfill_updates_existing_rows(self):
        self._make_legacy_db()
        store = Store(self.db_path)
        try:
            rows = store.list_submissions(ROOM, "Q1")
            self.assertEqual(rows, [("S01", "A")])
            store.backfill_correct(ROOM, "Q1", [("S01", 1)])
            self.assertEqual(store.correct_sum(ROOM, "Q1"), 1)
            # 再跑一次（收卷重复触发）结果不变
            store.backfill_correct(ROOM, "Q1", [("S01", 1)])
            self.assertEqual(store.correct_sum(ROOM, "Q1"), 1)
        finally:
            store.close()

    def test_answer_serialization_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = Store(Path(tmp) / "test.db")
            try:
                store.insert_submission(ROOM, "Q4", "S01", ["C", "A", "A"], "n1", 1000, 1)
                record = store.get_submission(ROOM, "Q4", "S01")
                self.assertEqual(record["answer"], ["A", "C"])
                store.insert_submission(ROOM, "Q1", "S01", "B", "n2", 1001, 2)
                self.assertEqual(store.get_submission(ROOM, "Q1", "S01")["answer"], "B")
                store.insert_submission(ROOM, "Q5", "S01", "TCP", "n3", 1002, 3)
                self.assertEqual(store.get_submission(ROOM, "Q5", "S01")["answer"], "TCP")
            finally:
                store.close()

    def test_decode_tolerates_legacy_text_starting_with_bracket(self):
        self.assertEqual(_decode_answer("[A,C"), "[A,C")
        self.assertEqual(_decode_answer('["A","C"]'), ["A", "C"])
        self.assertEqual(encode_answer(["C", "A"]), '["A","C"]')


if __name__ == "__main__":
    unittest.main()
