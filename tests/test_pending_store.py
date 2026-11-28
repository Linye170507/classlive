"""W3 / C1 验收：pending.json 契约（§5.2 用例 1~8）。"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from clients.pending import (
    FLUSH_JITTER_MAX,
    PendingStore,
    flush_decision,
    flush_delay,
)

STUDENT = "sim18"
QID = "Q1"


class PendingStoreTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.store = PendingStore(self.root, STUDENT)

    def tearDown(self):
        self._tmp.cleanup()

    # ------------------------------------------------------------------ 用例 1
    def test_draft_round_trip(self):
        saved = self.store.save(qid=QID, qtype="single", answer="B", state="draft")
        self.assertEqual(saved["version"], 1)
        self.assertEqual(saved["student_id"], STUDENT)
        self.assertEqual(saved["attempts"], 0)
        self.assertIsNone(saved["last_error"])

        loaded = self.store.load()
        self.assertIsNotNone(loaded)
        self.assertEqual(loaded["qid"], QID)
        self.assertEqual(loaded["type"], "single")
        self.assertEqual(loaded["answer"], "B")
        self.assertEqual(loaded["state"], "draft")
        self.assertEqual(loaded["nonce"], "")
        self.assertTrue(self.store.path.exists())

    # ------------------------------------------------------------------ 用例 2
    def test_list_answer_round_trip(self):
        """W4 预留：多选答案结构原样往返，不改版本号。"""
        self.store.save(qid=QID, qtype="multi", answer=["A", "C"], state="draft")
        loaded = self.store.load()
        self.assertEqual(loaded["answer"], ["A", "C"])
        self.assertEqual(loaded["type"], "multi")
        self.assertEqual(loaded["version"], 1)

    # ------------------------------------------------------------------ 用例 3
    def test_half_json_is_quarantined(self):
        self.store.dir.mkdir(parents=True, exist_ok=True)
        self.store.path.write_text('{"version": 1, "student_id": "sim18"', encoding="utf-8")
        self.assertIsNone(self.store.load())
        bad = list(self.store.dir.glob("pending.bad-*.json"))
        self.assertEqual(len(bad), 1)
        self.assertEqual(bad[0].read_text(encoding="utf-8")[:1], "{")

    def test_wrong_version_is_quarantined(self):
        self.store.save(qid=QID, qtype="single", answer="A", state="sent", nonce="n-1")
        data = json.loads(self.store.path.read_text(encoding="utf-8"))
        data["version"] = 2
        self.store.path.write_text(json.dumps(data), encoding="utf-8")

        self.assertIsNone(self.store.load())
        self.assertEqual(len(list(self.store.dir.glob("pending.bad-*.json"))), 1)

    def test_student_id_mismatch_is_quarantined(self):
        self.store.save(qid=QID, qtype="single", answer="A", state="draft")
        data = json.loads(self.store.path.read_text(encoding="utf-8"))
        data["student_id"] = "sim19"
        self.store.path.write_text(json.dumps(data), encoding="utf-8")
        self.assertIsNone(self.store.load())
        self.assertEqual(len(list(self.store.dir.glob("pending.bad-*.json"))), 1)

    # ------------------------------------------------------------------ 用例 4
    def test_clear_is_idempotent(self):
        self.store.save(qid=QID, qtype="single", answer="A", state="draft")
        self.store.clear("test")
        self.assertFalse(self.store.path.exists())
        self.store.clear("test-again")  # 二次调用不得抛异常
        self.assertIsNone(self.store.load())

    # ------------------------------------------------------------------ 用例 5
    def test_mark_sent_keeps_answer_and_adds_nonce(self):
        self.store.save(qid=QID, qtype="single", answer="C", state="draft")
        self.store.mark_sent("nonce-A")
        data = self.store.load()
        self.assertEqual(data["state"], "sent")
        self.assertEqual(data["answer"], "C")
        self.assertEqual(data["qid"], QID)
        self.assertEqual(data["type"], "single")
        self.assertEqual(data["nonce"], "nonce-A")
        self.assertEqual(data["attempts"], 0)

    def test_sent_requires_nonce(self):
        with self.assertRaises(ValueError):
            self.store.save(qid=QID, qtype="single", answer="A", state="sent")

    # ------------------------------------------------------------------ 用例 6
    def test_record_attempt_reaches_three_then_give_up(self):
        self.store.save(qid=QID, qtype="single", answer="A", state="sent", nonce="n-1")
        self.assertEqual(self.store.record_attempt(1004), 1)
        self.assertEqual(self.store.record_attempt(1004), 2)
        self.assertEqual(self.store.record_attempt(1004), 3)
        pending = self.store.load()
        self.assertEqual(pending["attempts"], 3)
        self.assertEqual(pending["last_error"], 1004)

        decision = flush_decision(
            pending,
            {
                "qid": QID,
                "room_state": "ACTIVE",
                "deadline_ts": 1,
                "my_submission": None,
            },
        )
        self.assertEqual(decision, "give_up")

    def test_note_error_does_not_consume_attempt(self):
        self.store.save(qid=QID, qtype="single", answer="A", state="sent", nonce="n-1")
        self.store.record_attempt()
        self.store.note_error(1002)
        pending = self.store.load()
        self.assertEqual(pending["attempts"], 1)
        self.assertEqual(pending["last_error"], 1002)

    # ------------------------------------------------------------------ 用例 7
    def test_flush_decision_branches(self):
        active = {"qid": QID, "room_state": "ACTIVE", "deadline_ts": 1793500000000}
        cases = [
            ("wait", None, {**active, "my_submission": None}, False),
            ("wait", {"qid": QID, "state": "sent"}, {**active, "qid": "Q2"}, False),
            ("landed", {"qid": QID, "state": "sent"}, {**active, "my_submission": {"answer": "A"}}, False),
            ("dead", {"qid": QID, "state": "sent"}, {**active, "room_state": "IDLE"}, False),
            ("dead", {"qid": QID, "state": "sent"}, {**active, "deadline_ts": None}, False),
            ("give_up", {"qid": QID, "state": "sent", "attempts": 3}, {**active, "my_submission": None}, False),
            ("wait", {"qid": QID, "state": "draft"}, {**active, "my_submission": None}, False),
            ("flush", {"qid": QID, "state": "draft"}, {**active, "my_submission": None}, True),
            ("flush", {"qid": QID, "state": "sent"}, {**active, "my_submission": None}, False),
        ]
        for expected, pending, resync, auto in cases:
            with self.subTest(expected=expected, pending=pending, auto=auto):
                self.assertEqual(
                    flush_decision(pending, resync, auto_submit_draft=auto), expected
                )

    # ------------------------------------------------------------------ 用例 8
    def test_flush_delay_is_bounded(self):
        samples = [flush_delay() for _ in range(200)]
        self.assertTrue(all(0.0 <= value <= FLUSH_JITTER_MAX for value in samples))
        self.assertGreater(max(samples), 0.0, "抖动应覆盖到非零区间")

    # ------------------------------------------------------------------ 附加
    def test_new_qid_overwrites_old_pending(self):
        self.store.save(qid=QID, qtype="single", answer="A", state="draft")
        self.store.record_attempt(1004)
        second = self.store.save(qid="Q2", qtype="single", answer="D", state="draft")
        self.assertEqual(second["qid"], "Q2")
        self.assertEqual(second["attempts"], 0)
        self.assertEqual(second["last_error"], None)

    def test_same_qid_preserves_created_ts_and_attempts(self):
        first = self.store.save(qid=QID, qtype="single", answer="A", state="draft")
        self.store.record_attempt(1005)
        second = self.store.save(qid=QID, qtype="single", answer="A", state="sent", nonce="n-2")
        self.assertEqual(second["created_ts"], first["created_ts"])
        self.assertEqual(second["attempts"], 1)
        self.assertEqual(second["nonce"], "n-2")


if __name__ == "__main__":
    unittest.main()
