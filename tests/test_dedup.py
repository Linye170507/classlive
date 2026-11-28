"""B 的验收：SQLite 重复插入返回 False、内存统计同人只计一次、并发计数精确、同一学生并发只回 1 个 ACK。"""

from __future__ import annotations

import concurrent.futures
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace

from protocol import messages
from server.main import ClassLiveServer
from server.stats import StatsAggregator
from server.store import Store


class StoreDedupTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "test.db"
        self.store = Store(self.db_path)

    def tearDown(self):
        self.store.close()
        self._tmp.cleanup()

    def test_duplicate_insert_returns_false(self):
        args = ("demo-room", "Q1", "S01", "A", "nonce-1", 1000, 1)
        self.assertTrue(self.store.insert_submission(*args))
        self.assertFalse(self.store.insert_submission(*args))
        self.assertEqual(self.store.count_submissions("demo-room", "Q1"), 1)

    def test_different_question_and_student_are_counted(self):
        self.assertTrue(self.store.insert_submission("demo-room", "Q1", "S01", "A", "n1", 1000, 1))
        self.assertTrue(self.store.insert_submission("demo-room", "Q2", "S01", "B", "n2", 1001, 2))
        self.assertTrue(self.store.insert_submission("demo-room", "Q1", "S02", "A", "n3", 1002, 3))
        self.assertEqual(self.store.count_submissions("demo-room", "Q1"), 2)
        self.assertEqual(self.store.count_submissions("demo-room", "Q2"), 1)

    def test_unique_index_exists_in_schema(self):
        conn = sqlite3.connect(self.db_path)
        try:
            indexes = conn.execute("PRAGMA index_list('submissions')").fetchall()
        finally:
            conn.close()
        unique_indexes = [row[1] for row in indexes if row[2] == 1]
        self.assertTrue(unique_indexes)


class StatsAggregatorTest(unittest.TestCase):
    def test_same_student_three_times_counts_once(self):
        stats = StatsAggregator()
        first, counts1 = stats.on_submit("Q1", "S01", "B")
        second, counts2 = stats.on_submit("Q1", "S01", "B")
        third, counts3 = stats.on_submit("Q1", "S01", "B")
        self.assertEqual([first, second, third], [True, False, False])
        self.assertEqual(counts1, counts2)
        self.assertEqual(counts2, counts3)
        self.assertEqual(stats.snapshot("Q1")["submitted"], 1)
        self.assertEqual(sum(stats.snapshot("Q1")["counts"].values()), 1)

    def test_same_student_different_questions_are_independent(self):
        stats = StatsAggregator()
        self.assertTrue(stats.on_submit("Q1", "S01", "A")[0])
        self.assertTrue(stats.on_submit("Q2", "S01", "C")[0])
        self.assertEqual(stats.snapshot("Q1")["submitted"], 1)
        self.assertEqual(stats.snapshot("Q2")["submitted"], 1)

    def test_fifty_threads_submit_exactly(self):
        stats = StatsAggregator()
        students = [f"S{i:02d}" for i in range(50)]

        def submit(student_id: str) -> bool:
            accepted, _ = stats.on_submit("Q1", student_id, "A")
            return accepted

        with concurrent.futures.ThreadPoolExecutor(max_workers=50) as pool:
            results = list(pool.map(submit, students))
        self.assertEqual(results.count(True), 50)
        snapshot = stats.snapshot("Q1")
        self.assertEqual(snapshot["submitted"], 50)
        self.assertEqual(snapshot["counts"]["A"], 50)


class RecordingConn:
    def __init__(self):
        self.sent: list[dict] = []
        self.sent_lock = threading.Lock()
        self.student_id = None
        self.session_id = None
        self.role = None

    def send(self, msg: dict) -> bool:
        with self.sent_lock:
            self.sent.append(msg)
        return True

    def close(self) -> None:
        pass


class SameStudentConcurrentTest(unittest.TestCase):
    """B2：同一学生并发重复提交——只回 1 个 ACK，其余 7 条应为 SUBMIT_DUP。

    这是 W3 补交场景的前置证明：学生重启抖动时可能连发两次 SUBMIT，
    必须确保「锁内判定 + 唯一索引」在并发下仍然只计一次票。
    """

    ROOM = "demo-room"
    STUDENT = "S001"
    CONCURRENCY = 8
    ROUNDS = 20

    def _build_server(self, db_path: Path) -> ClassLiveServer:
        config = {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": self.ROOM, "title": "并发同人测试房间"},
            "storage": {"path": str(db_path)},
            "questions": [
                {
                    "qid": "Q1",
                    "stem": "并发同人测试题",
                    "options": ["A", "B", "C", "D"],
                    "correct": "A",
                    "duration_s": 60,
                }
            ],
        }
        return ClassLiveServer(config)

    def test_concurrent_same_student_only_one_ack(self):
        with tempfile.TemporaryDirectory() as tmp:
            for round_index in range(self.ROUNDS):
                with self.subTest(round=round_index):
                    server = self._build_server(Path(tmp) / f"dup-{round_index}.db")
                    try:
                        teacher_conn = RecordingConn()
                        teacher = SimpleNamespace(
                            role=messages.ROLE_TEACHER, student_id="T01", conn=teacher_conn
                        )
                        server._on_q_start(
                            messages.make(messages.Q_START, self.ROOM, qid="Q1"), teacher
                        )

                        barrier = threading.Barrier(self.CONCURRENCY)
                        results: list[str] = []
                        results_lock = threading.Lock()

                        def worker(index: int) -> None:
                            conn = RecordingConn()
                            session = SimpleNamespace(
                                role=messages.ROLE_STUDENT, student_id=self.STUDENT, conn=conn
                            )
                            msg = messages.make(
                                messages.SUBMIT,
                                self.ROOM,
                                qid="Q1",
                                answer="A",
                                nonce=f"nonce-{index}",
                                local_ts=messages.now_ts(),
                            )
                            barrier.wait(timeout=2.0)
                            server._on_submit(msg, session)
                            with results_lock:
                                results.append(conn.sent[-1]["type"])

                        threads = [
                            threading.Thread(target=worker, args=(i,))
                            for i in range(self.CONCURRENCY)
                        ]
                        for thread in threads:
                            thread.start()
                        for thread in threads:
                            thread.join(timeout=5)

                        self.assertEqual(len(results), self.CONCURRENCY)
                        self.assertEqual(results.count(messages.SUBMIT_ACK), 1, results)
                        self.assertEqual(results.count(messages.SUBMIT_DUP), self.CONCURRENCY - 1, results)

                        snapshot = server.stats.snapshot("Q1")
                        self.assertEqual(snapshot["submitted"], 1)
                        self.assertEqual(sum(snapshot["counts"].values()), 1)
                        self.assertEqual(snapshot["counts"]["A"], 1)
                        self.assertEqual(server.store.count_submissions(self.ROOM, "Q1"), 1)
                    finally:
                        server.shutdown()


if __name__ == "__main__":
    unittest.main()
