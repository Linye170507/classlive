"""B7 验收：多题型（single / multi / fill）判分、校验、计票与端到端链路。

覆盖四层（方案 §2.3 的三层校验 + §2.4 计票口径）：
- `protocol/messages.py` 形状校验 → 1009；
- `server/room.py` 语义校验 → 1007；`judge()` 判分；
- `server/stats.py` 计票（multi 的 total > submitted；fill 走 freq）；
- `server/main.py` 提交 → ACK → 收卷回填 → Q_CLOSED / STATS / DB。
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from protocol import messages
from protocol.errors import E_BAD_REQUEST, E_INVALID_ANSWER, ProtocolError
from server.main import ClassLiveServer
from server.room import RoomManager
from server.stats import StatsAggregator

ROOM = "demo-room"


def _base(msg_type: str = messages.SUBMIT) -> dict:
    return messages.make(msg_type, ROOM)


def _submit_msg(qid: str, answer) -> dict:
    msg = _base(messages.SUBMIT)
    msg.update(qid=qid, answer=answer, nonce="n1", local_ts=messages.now_ts())
    return msg


QUESTIONS = [
    {
        "qid": "Q1",
        "stem": "单选测试",
        "options": ["A", "B", "C", "D"],
        "correct": "B",
        "duration_s": 60,
    },
    {
        "qid": "Q4",
        "stem": "多选测试",
        "qtype": "multi",
        "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
        "correct": "A,C",
        "duration_s": 60,
    },
    {
        "qid": "Q5",
        "stem": "填空测试",
        "qtype": "fill",
        "options": [],
        "correct": "TCP",
        "accept": ["TCP", "传输控制协议"],
        "duration_s": 60,
    },
]


def make_room() -> RoomManager:
    return RoomManager(ROOM, "题型测试房间", [dict(item) for item in QUESTIONS])


class JudgeTest(unittest.TestCase):
    def setUp(self):
        self.room = make_room()

    def test_single_judge(self):
        self.assertTrue(self.room.judge("Q1", "B"))
        self.assertFalse(self.room.judge("Q1", "A"))

    def test_multi_judge_uses_set_equality(self):
        self.assertTrue(self.room.judge("Q4", ["A", "C"]))
        self.assertTrue(self.room.judge("Q4", ["C", "A"]))
        self.assertFalse(self.room.judge("Q4", ["A"]))
        self.assertFalse(self.room.judge("Q4", ["A", "C", "D"]))

    def test_fill_judge_normalizes(self):
        self.assertTrue(self.room.judge("Q5", "TCP"))
        self.assertTrue(self.room.judge("Q5", " tcp "))
        self.assertTrue(self.room.judge("Q5", "ＴＣＰ"))  # 全角
        self.assertTrue(self.room.judge("Q5", "传输控制协议"))
        self.assertFalse(self.room.judge("Q5", "UDP"))


class ValidateAnswerTest(unittest.TestCase):
    def setUp(self):
        self.room = make_room()

    def _bad(self, qid: str, answer) -> None:
        with self.assertRaises(ProtocolError) as ctx:
            self.room.validate_answer(qid, answer)
        self.assertEqual(ctx.exception.code, E_INVALID_ANSWER)

    def _bad_shape(self, qid: str, answer) -> None:
        """题型相关的形状错误（single/fill 传 list、multi 传 str）按 R8 归 1009。"""
        with self.assertRaises(ProtocolError) as ctx:
            self.room.validate_answer(qid, answer)
        self.assertEqual(ctx.exception.code, E_BAD_REQUEST)

    def test_single_requires_known_key(self):
        self._bad("Q1", "E")
        self._bad("Q1", "a")

    def test_single_with_list_is_shape_error(self):
        self._bad_shape("Q1", ["A"])

    def test_multi_requires_list(self):
        self._bad_shape("Q4", "A")

    def test_multi_rejects_empty_and_duplicate(self):
        self._bad("Q4", [])
        self._bad("Q4", ["A", "A"])

    def test_multi_rejects_unknown_key(self):
        self._bad("Q4", ["A", "E"])

    def test_multi_rejects_more_than_4_items(self):
        """数组长度属语义层：>4 项统一走 1007（与填空超长口径一致）。"""
        self._bad("Q4", ["A", "B", "C", "D", "A"])
        self._bad("Q4", ["A", "B", "C", "D", "E", "A"])

    def test_fill_rejects_blank_and_oversize(self):
        self._bad("Q5", "   ")
        self._bad("Q5", "x" * 41)

    def test_fill_with_list_is_shape_error(self):
        self._bad_shape("Q5", ["TCP"])

    def test_legal_answers_pass(self):
        self.room.validate_answer("Q1", "B")
        self.room.validate_answer("Q4", ["A", "C"])
        self.room.validate_answer("Q5", "TCP")


class MessageShapeTest(unittest.TestCase):
    def test_answer_list_of_int_is_1009(self):
        with self.assertRaises(ProtocolError) as ctx:
            messages.validate(_submit_msg("Q4", ["A", 1]))
        self.assertEqual(ctx.exception.code, E_BAD_REQUEST)

    def test_answer_dict_is_1009(self):
        with self.assertRaises(ProtocolError) as ctx:
            messages.validate(_submit_msg("Q4", {"A": 1}))
        self.assertEqual(ctx.exception.code, E_BAD_REQUEST)

    def test_answer_list_too_long_passes_shape_layer(self):
        """>4 项是合法形状，长度由 room 语义层判 1007（与填空超长一致）。"""
        messages.validate(_submit_msg("Q4", ["A", "B", "C", "D", "A"]))

    def test_empty_list_passes_shape_layer(self):
        """空列表是合法形状，语义层（room）才判 1007。"""
        messages.validate(_submit_msg("Q4", []))

    def test_str_length_is_not_a_shape_error(self):
        """形状层拿不到 qtype：空串/超 40 字必须放行，由 room 判 1007（方案 §2.3）。"""
        for value in ("", "   ", "x" * 41):
            messages.validate(_submit_msg("Q5", value))

    def test_qtype_must_be_enum(self):
        msg = _base(messages.Q_STARTED)
        msg.update(
            qid="Q1",
            stem="题干",
            options=["A", "B"],
            deadline_ts=messages.now_ts() + 60000,
            server_ts=messages.now_ts(),
            qtype="essay",
        )
        with self.assertRaises(ProtocolError) as ctx:
            messages.validate(msg)
        self.assertEqual(ctx.exception.code, E_BAD_REQUEST)

    def test_stats_negative_correct_count_is_1009(self):
        msg = _base(messages.STATS)
        msg.update(qid="Q1", counts={"A": 1}, total=1, submitted=1, online=2, correct_count=-1)
        with self.assertRaises(ProtocolError) as ctx:
            messages.validate(msg)
        self.assertEqual(ctx.exception.code, E_BAD_REQUEST)


class StatsCountingTest(unittest.TestCase):
    def setUp(self):
        self.room = make_room()
        self.stats = StatsAggregator(self.room.option_keys)

    def test_multi_total_exceeds_submitted(self):
        for index in range(3):
            self.stats.on_submit("Q4", f"S{index}", ["A", "C"], is_correct=True)
        snapshot = self.stats.snapshot("Q4")
        self.assertEqual(snapshot["counts"], {"A": 3, "B": 0, "C": 3, "D": 0})
        self.assertEqual(snapshot["total"], 6)
        self.assertEqual(snapshot["submitted"], 3)
        self.assertEqual(snapshot["correct_count"], 3)

    def test_fill_uses_freq_and_merges_normalized_text(self):
        self.stats.on_submit("Q5", "S1", "TCP", is_correct=True)
        self.stats.on_submit("Q5", "S2", " tcp ", is_correct=True)
        self.stats.on_submit("Q5", "S3", "ＴＣＰ", is_correct=True)
        self.stats.on_submit("Q5", "S4", "UDP", is_correct=False)
        snapshot = self.stats.snapshot("Q5")
        self.assertEqual(snapshot["counts"], {})
        self.assertEqual(snapshot["freq"], {"tcp": 3, "udp": 1})
        self.assertEqual(snapshot["total"], 4)
        self.assertEqual(snapshot["submitted"], 4)
        self.assertEqual(snapshot["correct_count"], 3)

    def test_duplicate_submitter_counted_once(self):
        first, snap1 = self.stats.on_submit("Q4", "S1", ["A", "C"], is_correct=True)
        second, snap2 = self.stats.on_submit("Q4", "S1", ["B"], is_correct=False)
        self.assertTrue(first)
        self.assertFalse(second)
        self.assertEqual(snap1["total"], 2)
        self.assertEqual(snap2["total"], 2)
        self.assertEqual(snap2["correct_count"], 1)


class FakeConn:
    def __init__(self):
        self.sent: list[dict] = []
        self.student_id = None
        self.session_id = None
        self.role = None
        self.closed = False

    def send(self, msg: dict) -> bool:
        self.sent.append(msg)
        return True

    def close(self) -> None:
        self.closed = True

    def last_of(self, msg_type: str) -> dict | None:
        for msg in reversed(self.sent):
            if msg["type"] == msg_type:
                return msg
        return None

    def error_codes(self) -> list[int]:
        return [msg["code"] for msg in self.sent if msg["type"] == messages.ERROR]


class ServerIntegrationTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        config = {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": ROOM, "title": "题型测试房间"},
            "storage": {"path": str(root / "test.db")},
            "questions": [dict(item) for item in QUESTIONS],
        }
        self.server = ClassLiveServer(config)
        self.teacher = FakeConn()
        self._join("T01", role=messages.ROLE_TEACHER, conn=self.teacher)

    def tearDown(self):
        self.server.shutdown()
        self._tmp.cleanup()

    def _join(self, student_id: str, role: str = messages.ROLE_STUDENT, conn=None) -> FakeConn:
        conn = conn or FakeConn()
        self.server._on_message(
            messages.make(
                messages.JOIN,
                ROOM,
                student_id=student_id,
                nickname=student_id,
                role=role,
                token=f"tok-{student_id}",
                client_ver="classlive-1.2",
            ),
            conn,
        )
        return conn

    def _teacher_session(self):
        return self.server.registry.get("T01")

    def _start(self, qid: str) -> None:
        self.server._on_message(messages.make(messages.Q_START, ROOM, qid=qid), self.teacher)

    def _close(self, qid: str) -> None:
        self.server._on_message(messages.make(messages.Q_CLOSE, ROOM, qid=qid), self.teacher)

    def _submit(self, conn: FakeConn, qid: str, answer) -> None:
        self.server._on_message(_submit_msg(qid, answer), conn)

    def test_multi_submit_close_and_backfill(self):
        self._start("Q4")
        c1 = self._join("S01")
        c2 = self._join("S02")
        self._submit(c1, "Q4", ["A", "C"])
        self._submit(c2, "Q4", ["A"])
        self.assertEqual(c1.last_of(messages.SUBMIT_ACK)["qid"], "Q4")

        self._close("Q4")
        closed = self.teacher.last_of(messages.Q_CLOSED)
        self.assertEqual(closed["correct"], "A,C")
        self.assertEqual(closed["final_counts"], {"A": 2, "B": 0, "C": 1, "D": 0})
        stats = self.teacher.last_of(messages.STATS)
        self.assertEqual(stats["correct_count"], 1)

        self.assertEqual(self.server.store.correct_sum(ROOM, "Q4"), 1)
        record = self.server.store.get_submission(ROOM, "Q4", "S01")
        self.assertEqual(record["answer"], ["A", "C"])

    def test_fill_submit_cast_and_judge(self):
        self._start("Q5")
        conn = self._join("S01")
        self._submit(conn, "Q5", " tcp ")
        self._close("Q5")
        closed = self.teacher.last_of(messages.Q_CLOSED)
        self.assertEqual(closed["correct"], "TCP")
        self.assertEqual(closed["final_counts"], {"tcp": 1})
        self.assertEqual(self.server.store.correct_sum(ROOM, "Q5"), 1)

    def test_illegal_multi_answer_returns_1007(self):
        self._start("Q4")
        conn = self._join("S01")
        self._submit(conn, "Q4", ["A", "A"])
        self.assertEqual(conn.error_codes(), [E_INVALID_ANSWER])
        self.assertIsNone(conn.last_of(messages.SUBMIT_ACK))

    def test_bad_shape_answer_returns_1009(self):
        self._start("Q4")
        conn = self._join("S01")
        self._submit(conn, "Q4", 123)
        self.assertEqual(conn.error_codes(), [E_BAD_REQUEST])

    def test_fill_oversize_and_empty_answer_returns_1007(self):
        """§5.2 #5：41 字与空串是「形状对、语义错」，必须落到 1007 而不是 1009。"""
        self._start("Q5")
        conn = self._join("S01")
        self._submit(conn, "Q5", "x" * 41)
        self._submit(conn, "Q5", "")
        self.assertEqual(conn.error_codes(), [E_INVALID_ANSWER, E_INVALID_ANSWER])
        self.assertIsNone(conn.last_of(messages.SUBMIT_ACK))

    def test_resync_returns_list_answer(self):
        self._start("Q4")
        conn = self._join("S01")
        self._submit(conn, "Q4", ["A", "C"])
        self.server._on_message(messages.make(messages.RESYNC, ROOM, qid="Q4"), conn)
        state = conn.last_of(messages.RESYNC_STATE)
        self.assertEqual(state["my_submission"]["answer"], ["A", "C"])


if __name__ == "__main__":
    unittest.main()
