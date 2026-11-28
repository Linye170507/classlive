"""T3 验收（方案 §12.5）：R8 多题型的**兼容性测试**。

目的不是测多题型功能，而是证明第 3 周「只定契约、不落代码」是安全的：
新增的可选字段（`type` / `correct_count`）与新的答案形状（`"A,C"` / `list[str]`）
都不会让当前单选链路的校验器报错。
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from clients.pending import PendingStore
from protocol import messages
from protocol.errors import ProtocolError

ROOM = "demo-room"


def _base(msg_type: str) -> dict:
    return messages.make(msg_type, ROOM)


class QStartedContractTest(unittest.TestCase):
    def _q_started(self, **extra) -> dict:
        msg = _base(messages.Q_STARTED)
        msg.update(
            qid="Q1",
            stem="契约测试题",
            options=["A", "B", "C", "D"],
            deadline_ts=messages.now_ts() + 60000,
            server_ts=messages.now_ts(),
        )
        msg.update(extra)
        return msg

    def test_q_started_without_type_is_valid(self):
        """用例 1：缺 `qtype` → 校验通过（缺省即 single 的基线）。"""
        messages.validate(self._q_started())

    def test_q_started_with_qtype_is_valid(self):
        """用例 2：带可选 `qtype="multi"` → 未知可选字段不被拒（旧客户端不会被新服务端打断）。"""
        messages.validate(self._q_started(qtype="multi"))
        messages.validate(self._q_started(qtype="fill"))

    def test_envelope_type_cannot_be_shadowed(self):
        """题型字段必须是 `qtype`：覆盖信封 `type` 会直接失去判别符（校验器报未知类型）。"""
        with self.assertRaises(ProtocolError):
            messages.validate(self._q_started(type="multi"))


class StatsContractTest(unittest.TestCase):
    def _stats(self, **extra) -> dict:
        msg = _base(messages.STATS)
        msg.update(
            qid="Q1",
            counts={"A": 3, "B": 4, "C": 2, "D": 1},
            total=20,
            submitted=10,
            online=20,
        )
        msg.update(extra)
        return msg

    def test_stats_without_correct_count_is_valid(self):
        """用例 3a：不带 `correct_count` → 通过（当前服务端的实际形状）。"""
        messages.validate(self._stats())

    def test_stats_with_correct_count_is_valid(self):
        """用例 3b：带可选 `correct_count` → 通过。"""
        messages.validate(self._stats(correct_count=7))


class QClosedContractTest(unittest.TestCase):
    def test_q_closed_correct_stays_string(self):
        """用例 4：`correct="A,C"` 仍是 str → 通过（类型未变，不得改成数组）。"""
        msg = _base(messages.Q_CLOSED)
        msg.update(qid="Q1", final_counts={"A": 1, "C": 1}, correct="A,C")
        messages.validate(msg)
        self.assertIsInstance(msg["correct"], str)


class ResyncStateContractTest(unittest.TestCase):
    def test_my_submission_with_list_answer_is_valid(self):
        """用例 5：`my_submission.answer` 为 list → 通过（形状校验只看 dict，不看内部）。"""
        msg = _base(messages.RESYNC_STATE)
        msg.update(
            room_state="ACTIVE",
            qid="Q1",
            deadline_ts=messages.now_ts() + 60000,
            my_submission={"answer": ["A", "C"], "nonce": "n1", "submit_ts": messages.now_ts()},
        )
        messages.validate(msg)


class PendingListShapeTest(unittest.TestCase):
    def test_pending_answer_list_roundtrip(self):
        """用例 6：`pending.answer=["A","C"]` 往返 → 结构不变（W4 无需改文件结构/版本号）。"""
        with tempfile.TemporaryDirectory() as tmp:
            store = PendingStore(Path(tmp), "sim01")
            store.save(qid="Q1", qtype="multi", answer=["A", "C"], state="draft")
            loaded = store.load()
            self.assertEqual(loaded["answer"], ["A", "C"])
            self.assertEqual(loaded["type"], "multi")
            self.assertEqual(loaded["version"], 1)


if __name__ == "__main__":
    unittest.main()
