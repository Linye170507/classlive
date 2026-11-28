"""批量发题 / 看门狗 / 跨轮确认回归（复测 O1'）。

覆盖 5 条最容易回归的路径：
1. 批量发题共享 deadline，所有题同时 LIVE；
2. 批量内任意一题收卷 → 整批结束，每题只广播一次 Q_CLOSED，重复收卷回 1004；
3. ACK 丢失后 RESYNC 仍能拿到 my_submission；
4. 桥层：上一轮的迟到 ACK 不得推进新一轮，且新轮 ACK 带批次代次；
5. 到点回调只处理自己的题号（B9：人工收卷后不得误收刚发的新题）。
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from protocol import messages
from protocol.errors import E_Q_NOT_LIVE, ProtocolError
from server.main import ClassLiveServer
from server.room import Q_CLOSED, Q_LIVE
from web.bridge import Bridge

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


class RecordingBrowser:
    """最小 BrowserConn 替身：只记录桥下发的帧。"""

    def __init__(self):
        self.msgs: list[dict] = []

    def put(self, msg: dict) -> None:
        self.msgs.append(msg)


def make_config(db_path: Path) -> dict:
    return {
        "server": {"host": "127.0.0.1", "port": 0},
        "timing": {},
        "room": {"room_id": ROOM, "title": "批量回归房间"},
        "storage": {"path": str(db_path)},
        "questions": [
            {
                "qid": f"Q{i}",
                "stem": f"批量题 {i}",
                "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
                "correct": "A",
                "duration_s": 60,
            }
            for i in (1, 2, 3)
        ],
    }


class BatchTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.server = ClassLiveServer(make_config(Path(self._tmp.name) / "test.db"))
        self.teacher_conn = RecordingConn()
        self.server.registry.bind("T01", "tok-T01", self.teacher_conn, nickname="老师", role="teacher")
        self.student_conn = RecordingConn()
        self.server.registry.bind("S001", "tok-S001", self.student_conn, nickname="学生一", role="student")

    def tearDown(self):
        self.server.shutdown()
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    def _teacher(self):
        return self.server.registry.get("T01")

    def _student(self):
        return self.server.registry.get("S001")

    def _batch(self, qids=("Q1", "Q2"), duration_s: int = 60) -> dict:
        self.server._on_q_batch(
            messages.make(messages.Q_BATCH, ROOM, qids=list(qids), duration_s=duration_s),
            self._teacher(),
        )
        return next(m for m in self.student_conn.sent if m["type"] == messages.BATCH_STARTED)

    def _submit(self, qid: str, answer: str) -> None:
        self.server._on_submit(
            messages.make(
                messages.SUBMIT,
                ROOM,
                qid=qid,
                answer=answer,
                nonce=f"nonce-{qid}",
                local_ts=messages.now_ts(),
            ),
            self._student(),
        )

    def _resync(self, qid: str) -> dict:
        self.server._on_resync(messages.make(messages.RESYNC, ROOM, qid=qid), self._student())
        return [m for m in self.student_conn.sent if m["type"] == messages.RESYNC_STATE][-1]

    # ------------------------------------------------------------------ 用例
    def test_batch_shares_one_deadline(self):
        """BATCH_STARTED：qids 顺序下发，所有题同时 LIVE 且共用同一个 deadline_ts。"""
        started = self._batch(("Q1", "Q2"))
        self.assertEqual(started["qids"], ["Q1", "Q2"])
        self.assertEqual(len(started["questions"]), 2)
        deadlines = {self.server.room.get("Q1").deadline_ts, self.server.room.get("Q2").deadline_ts}
        self.assertEqual(len(deadlines), 1, "同批题必须共用同一个截止时间")
        self.assertEqual(deadlines.pop(), started["deadline_ts"])
        self.assertEqual(self.server.room.get("Q3").state, "DRAFT")

    def test_close_any_question_ends_whole_batch(self):
        """收 Q2 → Q1/Q2 全部 CLOSED，每题一条 Q_CLOSED；再收一次回 1004。"""
        self._batch(("Q1", "Q2"))
        self._submit("Q1", "A")
        self.server._on_q_close(messages.make(messages.Q_CLOSE, ROOM, qid="Q2"), self._teacher())

        self.assertEqual(self.server.room.get("Q1").state, Q_CLOSED)
        self.assertEqual(self.server.room.get("Q2").state, Q_CLOSED)
        closed_qids = [m["qid"] for m in self.teacher_conn.sent if m["type"] == messages.Q_CLOSED]
        self.assertEqual(sorted(closed_qids), ["Q1", "Q2"])
        with self.assertRaises(ProtocolError) as ctx:
            self.server._on_q_close(messages.make(messages.Q_CLOSE, ROOM, qid="Q1"), self._teacher())
        self.assertEqual(ctx.exception.code, E_Q_NOT_LIVE)

    def test_resync_recovers_lost_ack(self):
        """模拟 ACK 丢失：提交后 RESYNC 仍应返回 my_submission，客户端据此推进状态。"""
        self._batch(("Q1", "Q2"))
        self._submit("Q1", "A")
        state = self._resync("Q1")
        self.assertEqual(state["qid"], "Q1")
        self.assertTrue(state.get("my_submission"), "已提交的题必须回带 my_submission")
        self.assertFalse(self._resync("Q2").get("my_submission"))

    def test_late_ack_after_new_batch_is_dropped(self):
        """B10：上一轮迟到 ACK 不转发；新轮 ACK 转发并携带批次代次。"""
        bridge = Bridge(session_dir=self._tmp.name)
        session = bridge._get_session("a" * 32, messages.ROLE_STUDENT)
        conn = RecordingBrowser()
        session.conns.append(conn)
        session.join_sent = True

        bridge._on_server_message(
            session,
            messages.make(messages.BATCH_STARTED, ROOM, qids=["Q1"], questions=[], deadline_ts=messages.now_ts()),
        )
        session.submit_gen["Q1"] = session.batch_gen  # 第一轮提交
        bridge._on_server_message(
            session,
            messages.make(messages.BATCH_STARTED, ROOM, qids=["Q1"], questions=[], deadline_ts=messages.now_ts()),
        )

        before = len(conn.msgs)
        bridge._on_server_message(
            session,
            {
                "type": messages.SUBMIT_ACK,
                "msg_id": "m-late",
                "qid": "Q1",
                "accepted": True,
                "server_seq": 1,
            },
        )
        self.assertEqual(len(conn.msgs), before, "跨轮迟到 ACK 不得下发给浏览器")

        session.submit_gen["Q1"] = session.batch_gen  # 新一轮提交
        bridge._on_server_message(
            session,
            {
                "type": messages.SUBMIT_ACK,
                "msg_id": "m-new",
                "qid": "Q1",
                "accepted": True,
                "server_seq": 2,
            },
        )
        self.assertEqual(conn.msgs[-1]["_batch_gen"], session.batch_gen)

    def test_stale_deadline_does_not_close_new_question(self):
        """B9：Q1 手动收卷后再发 Q2，已出堆的 Q1 到点回调不得收掉 Q2。"""
        self.server._on_q_start(messages.make(messages.Q_START, ROOM, qid="Q1"), self._teacher())
        self.server._on_q_close(messages.make(messages.Q_CLOSE, ROOM, qid="Q1"), self._teacher())
        self.server._on_q_start(messages.make(messages.Q_START, ROOM, qid="Q2"), self._teacher())

        self.server._on_deadline("Q1")  # 迟到的旧定时器
        self.assertEqual(self.server.room.get("Q2").state, Q_LIVE, "旧定时器不得收掉新题")


if __name__ == "__main__":
    unittest.main()
