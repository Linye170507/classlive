"""A1 验收：自动收卷端到端——由 TimerScheduler 真实驱动，而不是手改 deadline_ts。"""

from __future__ import annotations

import tempfile
import time
import unittest
from pathlib import Path

from protocol import messages
from protocol.errors import (
    E_DEADLINE_PASSED,
    E_Q_NOT_LIVE,
    ProtocolError,
)
from server.main import ClassLiveServer
from server.room import Q_CLOSED, Q_LIVE, Q_DRAFT, ROOM_IDLE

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


class DeadlineTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        config = {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": ROOM, "title": "自动收卷测试房间"},
            "storage": {"path": str(Path(self._tmp.name) / "test.db")},
            "questions": [
                {
                    "qid": "Q1",
                    "stem": "倒计时测试题",
                    "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
                    "correct": "A",
                    "duration_s": 1,
                },
                {
                    "qid": "Q2",
                    "stem": "备用题",
                    "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
                    "correct": "B",
                    "duration_s": 1,
                },
            ],
        }
        self.server = ClassLiveServer(config)
        # serve_forever 之外单独启动定时器：测试只关心调度器本身
        self.server.timer.start()

        self.teacher_conn = RecordingConn()
        self.teacher_conn.student_id = "T01"
        self.server.registry.bind("T01", "tok-T01", self.teacher_conn, nickname="老师", role="teacher")

        self.student_conn = RecordingConn()
        self.student_conn.student_id = "S001"
        self.server.registry.bind("S001", "tok-S001", self.student_conn, nickname="学生一", role="student")

    def tearDown(self):
        self.server.shutdown()
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    def _teacher(self):
        return self.server.registry.get("T01")

    def _student(self):
        return self.server.registry.get("S001")

    def _start(self, qid: str = "Q1") -> None:
        self.server._on_q_start(messages.make(messages.Q_START, ROOM, qid=qid), self._teacher())

    def _close(self, qid: str = "Q1") -> None:
        self.server._on_q_close(messages.make(messages.Q_CLOSE, ROOM, qid=qid), self._teacher())

    def _submit(self, qid: str = "Q1", answer: str = "A", session=None) -> None:
        self.server._on_submit(
            messages.make(
                messages.SUBMIT,
                ROOM,
                qid=qid,
                answer=answer,
                nonce="nonce-deadline",
                local_ts=messages.now_ts(),
            ),
            session or self._student(),
        )

    @staticmethod
    def _wait_until(predicate, timeout: float = 3.0) -> bool:
        limit = time.monotonic() + timeout
        while time.monotonic() < limit:
            if predicate():
                return True
            time.sleep(0.02)
        return False

    @staticmethod
    def _closed_events(conn) -> list[dict]:
        return [m for m in conn.sent if m["type"] == messages.Q_CLOSED]

    # ------------------------------------------------------------------ 用例
    def test_auto_close_by_scheduler(self):
        """duration_s=1 发题 → 定时器到点收卷：题目 CLOSED，Q_CLOSED 只广播一次，堆内无残留。"""
        with self.assertLogs("classlive.server", level="INFO") as captured:
            self._start("Q1")
            # 收卷线程先改题目状态、随后才写 reason=deadline 日志。若等 state==CLOSED，
            # 主线程可能在 log.info 之前退出捕获上下文（负载下偶发漏捕），故以日志本身为同步点。
            self.assertTrue(
                self._wait_until(
                    lambda: any("reason=deadline" in line for line in captured.output),
                    timeout=2.5,
                ),
                f"2.5s 内未捕获自动收卷日志：{captured.output}",
            )

        deadline_lines = [line for line in captured.output if "reason=deadline" in line]
        self.assertEqual(len(deadline_lines), 1, captured.output)
        self.assertIn("Q_CLOSED qid=Q1", deadline_lines[0])

        self.assertEqual(self.server.room.get("Q1").state, Q_CLOSED)
        closed = self._closed_events(self.teacher_conn)
        self.assertEqual(len(closed), 1)
        self.assertEqual(closed[0]["qid"], "Q1")
        self.assertEqual(closed[0]["correct"], "A")

        # 堆与取消集合都不应残留（对应 A1 的「无残留任务」验收）
        timer = self.server.timer
        self.assertEqual(timer._heap, [])
        self.assertEqual(timer._cancelled, set())
        self.assertEqual(self.server.room.state, ROOM_IDLE)

    def test_submit_before_deadline_acked_after_rejected(self):
        """到点前 100ms 提交 → ACK；自动收卷后提交 → 1005（已截止）。"""
        self._start("Q1")
        question = self.server.room.get("Q1")
        self.assertEqual(question.state, Q_LIVE)

        remaining_ms = question.deadline_ts - messages.now_ts() - 100
        if remaining_ms > 0:
            time.sleep(remaining_ms / 1000.0)

        self._submit("Q1", "A")
        self.assertEqual(self.student_conn.sent[-1]["type"], messages.SUBMIT_ACK)
        self.assertEqual(self.server.store.count_submissions(ROOM, "Q1"), 1)

        self.assertTrue(
            self._wait_until(lambda: self.server.room.get("Q1").state == Q_CLOSED, timeout=2.5)
        )
        with self.assertRaises(ProtocolError) as ctx:
            self._submit("Q1", "B")
        # 到点收卷后提交：deadline_ts 已过 → 1005（而不是含糊的 1004）
        self.assertEqual(ctx.exception.code, E_DEADLINE_PASSED)

        snapshot = self.server.stats.snapshot("Q1")
        self.assertEqual(snapshot["submitted"], 1, "收卷后的迟到提交不得计票")

    def test_manual_close_then_timer_fires_only_once(self):
        """Q_CLOSE 先到、定时器后到 → 只出现一次 Q_CLOSED（W1 复审残留观察 S3）。"""
        self._start("Q1")
        deadline_ts = self.server.room.get("Q1").deadline_ts
        self._close("Q1")

        self.assertEqual(len(self._closed_events(self.teacher_conn)), 1)
        self.assertEqual(self.server.room.get("Q1").state, Q_CLOSED)

        # 等过原定截止时间，让定时任务被弹出并取消
        wait_ms = max(0, deadline_ts - messages.now_ts()) + 300
        time.sleep(wait_ms / 1000.0)

        self.assertEqual(
            len(self._closed_events(self.teacher_conn)), 1, "手工收卷后定时器不得再广播一次"
        )
        self.assertEqual(self.server.timer._heap, [])
        self.assertEqual(self.server.timer._cancelled, set())
        self.assertEqual(self.server.room.get("Q2").state, Q_DRAFT)

    def test_deadline_rejects_late_submit_with_1005(self):
        """越过截止时间但尚未被定时器收卷时，提交回 1005（服务端权威时间兜底）。"""
        self._start("Q1")
        self.server.room.get("Q1").deadline_ts = messages.now_ts() - 1
        with self.assertRaises(ProtocolError) as ctx:
            self._submit("Q1", "A")
        self.assertEqual(ctx.exception.code, E_DEADLINE_PASSED)


if __name__ == "__main__":
    unittest.main()
