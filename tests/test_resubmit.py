"""A3 验收：断线补交端到端（方案 §5.2 用例 9~13 + M3 的 17→20）。

测试策略：进程内起一个真实 `ClassLiveServer`（不监听 socket，不走线程），
用 `FakeConn` 直接驱动 `_on_join` / `_on_resync` / `_on_submit`，
客户端侧复用生产代码 `PendingStore` 与 `flush_decision`——
被测的是「DB 幂等 + 本地缓存 + 补交决策」这条真实数据路径，
不是另写一套模拟逻辑。
"""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from clients.pending import GIVE_UP_ATTEMPTS, PendingStore, flush_decision
from protocol import messages
from protocol.errors import E_Q_NOT_LIVE, ProtocolError
from server.main import ClassLiveServer

ROOM = "demo-room"


class FakeConn:
    """最小连接替身：记录收到的消息，保留 registry 需要的三个属性。"""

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

    def types(self) -> list[str]:
        return [msg["type"] for msg in self.sent]

    def last_of(self, msg_type: str) -> dict | None:
        for msg in reversed(self.sent):
            if msg["type"] == msg_type:
                return msg
        return None


class ResubmitBase(unittest.TestCase):
    DURATION_S = 60

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.pending_root = root / "sim"
        config = {
            # 用例 12 需要「换新 token 接管旧会话」，显式打开教室场景的放行开关
            "server": {"host": "127.0.0.1", "port": 0, "allow_student_takeover": True},
            "timing": {},
            "room": {"room_id": ROOM, "title": "补交测试房间"},
            "storage": {"path": str(root / "test.db")},
            "questions": [
                {
                    "qid": "Q1",
                    "stem": "补交测试题",
                    "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
                    "correct": "B",
                    "duration_s": self.DURATION_S,
                },
                {
                    "qid": "Q2",
                    "stem": "备用题",
                    "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
                    "correct": "A",
                    "duration_s": self.DURATION_S,
                },
            ],
        }
        self.server = ClassLiveServer(config)
        # 不启动 timer 线程：deadline 远未到，收卷由用例显式触发
        self.teacher_conn = FakeConn()
        self._join("T01", "tok-T01", role=messages.ROLE_TEACHER)

    def tearDown(self):
        self.server.shutdown()
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    def _join(self, student_id: str, token: str, role: str = messages.ROLE_STUDENT) -> FakeConn:
        conn = self.teacher_conn if role == messages.ROLE_TEACHER else FakeConn()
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
        return conn

    def _teacher(self):
        return self.server.registry.get("T01")

    def _start(self, qid: str = "Q1") -> None:
        self.server._on_q_start(messages.make(messages.Q_START, ROOM, qid=qid), self._teacher())

    def _close(self, qid: str = "Q1") -> None:
        self.server._on_q_close(messages.make(messages.Q_CLOSE, ROOM, qid=qid), self._teacher())

    def _resync(self, session, qid: str) -> dict:
        self.server._on_resync(messages.make(messages.RESYNC, ROOM, qid=qid), session)
        state = session.conn.last_of(messages.RESYNC_STATE)
        self.assertIsNotNone(state, "服务端未回 RESYNC_STATE")
        return state

    def _submit(self, session, qid: str, answer: str, nonce: str) -> dict:
        self.server._on_submit(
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
        return session.conn.sent[-1]

    def _store(self, student_id: str) -> PendingStore:
        return PendingStore(self.pending_root, student_id)

    def _rows(self, qid: str = "Q1") -> int:
        return self.server.store.count_submissions(ROOM, qid)


class ResubmitE2ETest(ResubmitBase):
    # ------------------------------------------------------------------ 用例 9
    def test_draft_survives_crash_and_flushes_after_reconnect(self):
        """用例 9：draft → 断线 → 同 token 重连 → RESYNC 判定 flush → 补交成功。"""
        store = self._store("sim18")
        store.save(qid="Q1", qtype="single", answer="B", state="draft")

        self._start("Q1")
        conn1 = self._join("sim18", "tok-18")
        session1 = self.server.registry.get("sim18")
        old_session_id = session1.session_id
        self.assertIn(messages.Q_STARTED, conn1.types(), "JOIN 时应补发当前 LIVE 题")

        # 进程被杀：连接标记 DEAD，会话在保留期内仍在
        self.server.registry.remove_conn(conn1)

        conn2 = self._join("sim18", "tok-18")
        session2 = self.server.registry.get("sim18")
        self.assertEqual(session2.session_id, old_session_id, "同 token 应认领旧会话")

        pending = store.load()
        resync = self._resync(session2, pending["qid"])
        self.assertIsNone(resync["my_submission"])
        self.assertEqual(resync["room_state"], "ACTIVE")
        self.assertIsNotNone(resync["deadline_ts"])
        self.assertEqual(flush_decision(pending, resync, auto_submit_draft=True), "flush")

        nonce = "nonce-18-w3"
        store.record_attempt()
        store.save(qid="Q1", qtype="single", answer="B", state="sent", nonce=nonce)
        ack = self._submit(session2, "Q1", "B", nonce)

        self.assertEqual(ack["type"], messages.SUBMIT_ACK)
        self.assertEqual(self._rows("Q1"), 1)
        self.assertEqual(self.server.stats.snapshot("Q1")["submitted"], 1)
        store.clear("ack")
        self.assertIsNone(store.load())

    # ------------------------------------------------------------------ 用例 10
    def test_already_landed_does_not_resubmit(self):
        """用例 10：已计票 → 重启 → my_submission 非空 → 不发 SUBMIT，行数不变。"""
        self._start("Q1")
        conn1 = self._join("sim01", "tok-01")
        session1 = self.server.registry.get("sim01")
        store = self._store("sim01")

        nonce = "nonce-01-w3"
        store.save(qid="Q1", qtype="single", answer="B", state="sent", nonce=nonce)
        ack = self._submit(session1, "Q1", "B", nonce)
        self.assertEqual(ack["type"], messages.SUBMIT_ACK)
        # 模拟 ACK 丢失：本地缓存未清理就崩溃
        self.assertEqual(self._rows("Q1"), 1)

        self.server.registry.remove_conn(conn1)
        conn2 = self._join("sim01", "tok-01")
        session2 = self.server.registry.get("sim01")

        pending = store.load()
        resync = self._resync(session2, pending["qid"])
        self.assertIsNotNone(resync["my_submission"])
        self.assertEqual(resync["my_submission"]["answer"], "B")
        self.assertEqual(flush_decision(pending, resync, auto_submit_draft=True), "landed")

        # landed 分支客户端只清缓存，不发送 SUBMIT
        self.assertNotIn(messages.SUBMIT_ACK, conn2.types())
        self.assertEqual(self._rows("Q1"), 1)
        store.clear("landed")

    # ------------------------------------------------------------------ 用例 11
    def test_closed_question_reports_dead_and_never_resubmits(self):
        """用例 11：收卷后重启 → room_state 非 ACTIVE → dead，不补交，行数不变。"""
        store = self._store("sim19")
        store.save(qid="Q1", qtype="single", answer="C", state="draft")

        self._start("Q1")
        conn1 = self._join("sim19", "tok-19")
        self._close("Q1")
        self.server.registry.remove_conn(conn1)

        conn2 = self._join("sim19", "tok-19")
        session2 = self.server.registry.get("sim19")

        pending = store.load()
        resync = self._resync(session2, pending["qid"])
        self.assertNotEqual(resync["room_state"], "ACTIVE")
        self.assertIsNone(resync["deadline_ts"], "无 LIVE 题时 deadline_ts 应为 null")
        self.assertEqual(flush_decision(pending, resync, auto_submit_draft=True), "dead")

        self.assertEqual(self._rows("Q1"), 0)
        with self.assertRaises(ProtocolError) as ctx:
            self._submit(session2, "Q1", "C", "nonce-19-w3")
        self.assertEqual(ctx.exception.code, E_Q_NOT_LIVE)
        store.clear("q_closed")

    # ------------------------------------------------------------------ 用例 12
    def test_new_token_takeover_still_resubmits(self):
        """用例 12：超 60s 保留期后换新 token（新 session_id）仍能补交 → 不依赖会话。"""
        store = self._store("sim20")
        store.save(qid="Q1", qtype="single", answer="D", state="draft")

        self._start("Q1")
        conn1 = self._join("sim20", "tok-20-old")
        session1 = self.server.registry.get("sim20")
        old_session_id = session1.session_id
        self.server.registry.remove_conn(conn1)

        conn2 = self._join("sim20", "tok-20-new")
        session2 = self.server.registry.get("sim20")
        self.assertNotEqual(session2.session_id, old_session_id, "换新 token 应重建会话")

        pending = store.load()
        resync = self._resync(session2, pending["qid"])
        self.assertIsNone(resync["my_submission"])
        self.assertEqual(flush_decision(pending, resync, auto_submit_draft=True), "flush")

        store.record_attempt()
        store.save(qid="Q1", qtype="single", answer="D", state="sent", nonce="nonce-20-w3")
        ack = self._submit(session2, "Q1", "D", "nonce-20-w3")
        self.assertEqual(ack["type"], messages.SUBMIT_ACK)
        self.assertEqual(self._rows("Q1"), 1)
        store.clear("ack")

    # ------------------------------------------------------------------ 用例 13
    def test_attempts_cap_gives_up_without_sending(self):
        """用例 13：attempts 达到 3 → 第 4 次重连 give_up，不再发 SUBMIT。"""
        store = self._store("sim18")
        store.save(qid="Q1", qtype="single", answer="B", state="draft")
        for _ in range(GIVE_UP_ATTEMPTS):
            store.record_attempt()

        self._start("Q1")
        conn1 = self._join("sim18", "tok-18")
        session = self.server.registry.get("sim18")
        conn1.sent.clear()

        pending = store.load()
        resync = self._resync(session, pending["qid"])
        self.assertEqual(int(pending["attempts"]), GIVE_UP_ATTEMPTS)
        self.assertEqual(flush_decision(pending, resync, auto_submit_draft=True), "give_up")
        self.assertNotIn(messages.SUBMIT_ACK, conn1.types())
        self.assertEqual(self._rows("Q1"), 0)

        store.clear("give_up")
        self.assertIsNone(store.load())

    # ------------------------------------------------------------------ M3
    def test_kill_three_unsubmitted_then_reconnect_reaches_20(self):
        """M3 判据（进程内版）：20 人在线、17 人已交 → 杀 3 个未交 → 重连补交 → 20/20 且无重复行。"""
        self._start("Q1")

        sessions: dict[str, object] = {}
        conns: dict[str, FakeConn] = {}
        for index in range(1, 21):
            student_id = f"sim{index:02d}"
            conns[student_id] = self._join(student_id, f"tok-{index:02d}")
            sessions[student_id] = self.server.registry.get(student_id)

        # sim01~17 正常提交
        for index in range(1, 18):
            student_id = f"sim{index:02d}"
            self._submit(sessions[student_id], "Q1", "B", f"nonce-{index:02d}")
        self.assertEqual(self.server.stats.snapshot("Q1")["submitted"], 17)

        killed = ("sim18", "sim19", "sim20")
        # sim18~20「答了不交」：draft 落盘
        for student_id in killed:
            self._store(student_id).save(
                qid="Q1", qtype="single", answer="B", state="draft"
            )
            self.server.registry.remove_conn(conns[student_id])

        # 重连 3 个：同 token 认领旧会话 → RESYNC → flush → 补交
        for student_id in killed:
            conn = self._join(student_id, f"tok-{student_id[-2:]}")
            session = self.server.registry.get(student_id)
            store = self._store(student_id)
            pending = store.load()
            resync = self._resync(session, pending["qid"])
            self.assertEqual(
                flush_decision(pending, resync, auto_submit_draft=True), "flush", student_id
            )
            store.record_attempt()
            store.save(qid="Q1", qtype="single", answer="B", state="sent", nonce=f"nonce-{student_id}")
            ack = self._submit(session, "Q1", "B", f"nonce-{student_id}")
            self.assertEqual(ack["type"], messages.SUBMIT_ACK, student_id)
            store.clear("ack")

        for student_id in killed:
            self.assertIsNone(self._store(student_id).load(), student_id)

        self.assertEqual(self.server.stats.snapshot("Q1")["submitted"], 20)
        self.assertEqual(self._rows("Q1"), 20)
        self.assertEqual(sum(self.server.stats.snapshot("Q1")["counts"].values()), 20)
        self.assertEqual(self.server.registry.online_count(), 20)

        self._close("Q1")
        closed = self.teacher_conn.last_of(messages.Q_CLOSED)
        self.assertEqual(sum(int(v) for v in closed["final_counts"].values()), 20)

        conn = sqlite3.connect(self.server.store.db_path)
        try:
            duplicated = conn.execute(
                "SELECT room_id, qid, student_id, COUNT(*) FROM submissions "
                "GROUP BY room_id, qid, student_id HAVING COUNT(*) > 1"
            ).fetchall()
        finally:
            conn.close()
        self.assertEqual(duplicated, [], "补交不得产生重复行")


if __name__ == "__main__":
    unittest.main()
