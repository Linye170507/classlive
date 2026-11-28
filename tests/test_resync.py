"""A4 验收：服务端 `RESYNC_STATE` 复核（方案 §3.1 A4 的三条判据）。

补交的正确性依赖 `my_submission` **来自 DB 而非内存**，因此这里重点证明：
收卷之后仍能查到已计票记录；`qid=""` 会按 `_last_qid` 兜底；无 LIVE 题时 `deadline_ts=null`。
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from protocol import messages
from server.main import ClassLiveServer
from server.room import ROOM_IDLE

ROOM = "demo-room"


class FakeConn:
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

    def last_of(self, msg_type: str) -> dict | None:
        for msg in reversed(self.sent):
            if msg["type"] == msg_type:
                return msg
        return None


class ResyncStateTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        config = {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": ROOM, "title": "RESYNC 复核房间"},
            "storage": {"path": str(root / "test.db")},
            "questions": [
                {
                    "qid": "Q1",
                    "stem": "复核题",
                    "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
                    "correct": "B",
                    "duration_s": 60,
                },
                {
                    "qid": "Q2",
                    "stem": "备用题",
                    "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
                    "correct": "A",
                    "duration_s": 60,
                },
            ],
        }
        self.server = ClassLiveServer(config)
        self.teacher_conn = FakeConn()
        self._join("T01", "tok-T01", messages.ROLE_TEACHER)
        self.student_conn = FakeConn()
        self._join("S001", "tok-S001", messages.ROLE_STUDENT)

    def tearDown(self):
        self.server.shutdown()
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    def _join(self, student_id: str, token: str, role: str) -> None:
        conn = self.teacher_conn if role == messages.ROLE_TEACHER else self.student_conn
        self.server._on_join(
            messages.make(
                messages.JOIN,
                ROOM,
                student_id=student_id,
                nickname=student_id,
                role=role,
                token=token,
                client_ver="classlive-1.0",
            ),
            conn,
        )

    def _teacher(self):
        return self.server.registry.get("T01")

    def _student(self):
        return self.server.registry.get("S001")

    def _start(self, qid: str = "Q1") -> None:
        self.server._on_q_start(messages.make(messages.Q_START, ROOM, qid=qid), self._teacher())

    def _close(self, qid: str = "Q1") -> None:
        self.server._on_q_close(messages.make(messages.Q_CLOSE, ROOM, qid=qid), self._teacher())

    def _submit(self, qid: str = "Q1", answer: str = "B", nonce: str = "nonce-a4") -> None:
        self.server._on_submit(
            messages.make(
                messages.SUBMIT,
                ROOM,
                qid=qid,
                answer=answer,
                nonce=nonce,
                local_ts=messages.now_ts(),
            ),
            self._student(),
        )

    def _resync(self, qid: str) -> dict:
        self.student_conn.sent.clear()
        self.server._on_resync(messages.make(messages.RESYNC, ROOM, qid=qid), self._student())
        state = self.student_conn.last_of(messages.RESYNC_STATE)
        self.assertIsNotNone(state, "服务端未回 RESYNC_STATE")
        messages.validate(state)  # 线上契约不得被新增语义破坏
        return state

    # ------------------------------------------------------------------ 用例
    def test_my_submission_survives_question_close(self):
        """①题目 CLOSED 后 `my_submission` 仍正确返回（来自 DB，不是内存）。"""
        self._start("Q1")
        self._submit("Q1", "B", "nonce-a4")
        self._close("Q1")

        state = self._resync("Q1")
        self.assertEqual(state["qid"], "Q1")
        self.assertEqual(state["room_state"], ROOM_IDLE)
        self.assertIsNone(state["deadline_ts"])
        self.assertIsNotNone(state["my_submission"])
        self.assertEqual(state["my_submission"]["answer"], "B")
        self.assertEqual(self.server.store.count_submissions(ROOM, "Q1"), 1)

    def test_empty_qid_falls_back_to_last_qid(self):
        """②`qid=""` 时按 `_last_qid` 兜底（客户端不指定题号也能查到计票）。"""
        self._start("Q1")
        self._submit("Q1", "B", "nonce-a4")
        self._close("Q1")

        state = self._resync("")
        self.assertEqual(state["qid"], "Q1")
        self.assertIsNotNone(state["my_submission"])

    def test_no_live_question_reports_null_deadline(self):
        """③无 LIVE 题时 `deadline_ts=null`，未提交时 `my_submission=null`。"""
        state = self._resync("")
        self.assertEqual(state["qid"], "")
        self.assertIsNone(state["deadline_ts"])
        self.assertIsNone(state["my_submission"])


if __name__ == "__main__":
    unittest.main()
