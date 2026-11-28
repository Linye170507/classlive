"""A3 验收：config.json 非法题目配置必须在启动期（RoomManager 构造）就失败。

覆盖三类核心规则：
1. correct 不在本题选项键内 → ValueError；
2. duration_s = 0 → ValueError（定时收卷会立即触发）；
3. 题型专属规则（multi 的 correct 串、fill 的 accept/options）。
另附「各题选项数允许不同」「重复 qid 被拒」「空 stem 被拒」等辅助用例。

> W4 变更：取消「跨题选项数必须一致」的旧约束（`option_keys(qid)` 已按题取键），
> `option_keys` 由属性改为方法。
"""

from __future__ import annotations

import unittest

from server.room import RoomManager

ROOM = "demo-room"


def _question(qid: str = "Q1", options: int = 4, correct: str = "A", duration_s: int = 60) -> dict:
    return {
        "qid": qid,
        "stem": f"测试题 {qid}",
        "options": [f"选项{i}" for i in range(options)],
        "correct": correct,
        "duration_s": duration_s,
    }


def _multi(qid: str = "Q4", correct: str = "A,C") -> dict:
    return {
        "qid": qid,
        "stem": f"多选题 {qid}",
        "qtype": "multi",
        "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
        "correct": correct,
        "duration_s": 60,
    }


def _fill(qid: str = "Q5", accept: list[str] | None = None, correct: str | None = None) -> dict:
    accept = ["TCP", "传输控制协议"] if accept is None else accept
    return {
        "qid": qid,
        "stem": f"填空题 {qid}",
        "qtype": "fill",
        "options": [],
        "correct": accept[0] if correct is None else correct,
        "accept": accept,
        "duration_s": 60,
    }


class ConfigValidationTest(unittest.TestCase):
    def _build(self, questions: list[dict]) -> RoomManager:
        return RoomManager(ROOM, "配置校验房间", questions)

    # ------------------------------------------------------------------ 通过路径
    def test_valid_config_builds(self):
        room = self._build([_question("Q1"), _question("Q2", correct="B")])
        self.assertEqual(room.option_keys("Q1"), ("A", "B", "C", "D"))
        self.assertEqual(len(room.all_questions()), 2)

    def test_option_count_may_differ_across_questions(self):
        """W4 起按 qid 取键，各题选项数可以不同（旧的跨题一致性约束已取消）。"""
        room = self._build([_question("Q1", options=4), _question("Q2", options=3, correct="C")])
        self.assertEqual(room.option_keys("Q1"), ("A", "B", "C", "D"))
        self.assertEqual(room.option_keys("Q2"), ("A", "B", "C"))

    def test_multi_config_normalized(self):
        """multi 的 correct 写回前按字典序去重：'C,A,A' → 'A,C'。"""
        room = self._build([_multi(correct="C,A,A")])
        self.assertEqual(room.get("Q4").correct, "A,C")

    def test_fill_config_normalized(self):
        room = self._build([_fill()])
        question = room.get("Q5")
        self.assertEqual(question.qtype, "fill")
        self.assertEqual(question.options, [])
        self.assertEqual(question.correct, "TCP")
        self.assertEqual(question.keys, ())

    # ------------------------------------------------------------------ 失败路径
    def test_correct_out_of_range_rejected(self):
        """correct=D 但本题只有 3 个选项（键为 A/B/C）→ 启动失败。"""
        with self.assertRaises(ValueError) as ctx:
            self._build([_question("Q1", options=3, correct="D")])
        self.assertIn("correct", str(ctx.exception))

    def test_zero_duration_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            self._build([_question("Q1", duration_s=0)])
        self.assertIn("duration_s", str(ctx.exception))

    def test_empty_stem_rejected(self):
        question = _question("Q1")
        question["stem"] = "   "
        with self.assertRaises(ValueError) as ctx:
            self._build([question])
        self.assertIn("stem", str(ctx.exception))

    def test_duplicate_qid_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            self._build([_question("Q1"), _question("Q1")])
        self.assertIn("重复 qid", str(ctx.exception))

    def test_unknown_qtype_rejected(self):
        question = _question("Q1")
        question["qtype"] = "essay"
        with self.assertRaises(ValueError) as ctx:
            self._build([question])
        self.assertIn("qtype", str(ctx.exception))

    def test_multi_correct_with_unknown_key_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            self._build([_multi(correct="A,E")])
        self.assertIn("非", str(ctx.exception))

    def test_multi_with_accept_rejected(self):
        question = _multi()
        question["accept"] = ["A,C"]
        with self.assertRaises(ValueError) as ctx:
            self._build([question])
        self.assertIn("accept", str(ctx.exception))

    def test_fill_with_options_rejected(self):
        question = _fill()
        question["options"] = ["A", "B"]
        with self.assertRaises(ValueError) as ctx:
            self._build([question])
        self.assertIn("options", str(ctx.exception))

    def test_fill_correct_must_equal_first_accept(self):
        question = _fill(accept=["TCP", "传输控制协议"], correct="传输控制协议")
        with self.assertRaises(ValueError) as ctx:
            self._build([question])
        self.assertIn("accept[0]", str(ctx.exception))

    def test_fill_without_accept_rejected(self):
        question = _fill()
        question["accept"] = []
        with self.assertRaises(ValueError) as ctx:
            self._build([question])
        self.assertIn("accept", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
