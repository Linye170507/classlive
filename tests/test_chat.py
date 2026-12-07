"""v1.23 聊天：私聊可见性、禁言、LIVE 锁定、多房间隔离与持久化。

重点不是「能不能发」，而是**不该收到的人一条都收不到**：
- 私聊只投给目标会话，绝不走全班广播；
- 禁言/LIVE 锁定由服务端判定（客户端把按钮置灰只是提示）；
- 学号只在房间内唯一，聊天键必须带 room_id。
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from protocol import messages
from protocol.errors import (
    E_BAD_REQUEST,
    E_CHAT_MUTED,
    E_CHAT_TARGET_OFFLINE,
    E_ROLE_FORBIDDEN,
    ProtocolError,
)
from server.main import ClassLiveServer
from server.registry import CONN_DEAD

ROOM = "demo-room"
ROOM_B = "room-b"


class RecordingConn:
    def __init__(self, room_id: str = ROOM) -> None:
        self.sent: list[dict] = []
        self.student_id = None
        self.session_id = None
        self.role = None
        self.room_id = room_id
        self.lobby = False
        self.closed = False

    def send(self, msg: dict) -> bool:
        self.sent.append(msg)
        return True

    def close(self) -> None:
        self.closed = True

    def last(self, msg_type: str) -> dict | None:
        for item in reversed(self.sent):
            if item.get("type") == msg_type:
                return item
        return None

    def types(self) -> list[str]:
        return [item.get("type") for item in self.sent]

    def clear(self) -> None:
        self.sent.clear()


def _join_msg(student_id: str, role: str = messages.ROLE_STUDENT, room_id: str = ROOM) -> dict:
    return messages.make(
        messages.JOIN,
        room_id,
        student_id=student_id,
        nickname=student_id,
        role=role,
        token=f"tok-{student_id}",
        client_ver="classlive-test",
    )


class ChatTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "chat.db"
        config = {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": ROOM, "title": "聊天测试房间"},
            "storage": {"path": str(self.db_path)},
            "chat": {"enabled": True, "student_can_broadcast": True, "mute_during_live": True},
            "questions": [
                {
                    "qid": "Q1",
                    "stem": "测试题 Q1",
                    "options": ["A", "B"],
                    "correct": "A",
                    "duration_s": 60,
                }
            ],
        }
        self.server = ClassLiveServer(config)
        self.teacher_conn = RecordingConn()
        self.s1_conn = RecordingConn()
        self.s2_conn = RecordingConn()
        self._join(self.teacher_conn, "T01", messages.ROLE_TEACHER)
        self._join(self.s1_conn, "S001")
        self._join(self.s2_conn, "S002")

    def tearDown(self) -> None:
        self.server.shutdown()
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    def _join(self, conn: RecordingConn, student_id: str, role=messages.ROLE_STUDENT, room_id=ROOM):
        conn.room_id = room_id
        self.server._on_message(_join_msg(student_id, role, room_id), conn)
        self.assertIsNone(conn.last(messages.ERROR), f"{student_id} 加入失败")

    def _send(self, conn: RecordingConn, msg_type: str, *, room_id: str = ROOM, **fields) -> dict:
        msg = messages.make(msg_type, room_id, **fields)
        self.server._on_message(msg, conn)
        return msg

    def _chat(self, conn, *, scope="room", to="", text="hello", mentions=None, room_id=ROOM):
        return self._send(
            conn,
            messages.CHAT_SEND,
            room_id=room_id,
            scope=scope,
            to=to,
            text=text,
            client_msg_id="cid-" + text,
            mentions=mentions or [],
        )

    def _flush_db(self) -> None:
        """等待 fire-and-forget 的聊天写入落库。"""
        self.server.store._queue.join()

    # ------------------------------------------------------------------ 私聊
    def test_student_private_only_reaches_teacher(self):
        self.s1_conn.clear()
        self.s2_conn.clear()
        self.teacher_conn.clear()
        self._chat(self.s1_conn, scope="private", to="", text="老师这题没听懂")

        self.assertIsNotNone(self.teacher_conn.last(messages.CHAT_MESSAGE))
        self.assertIsNone(self.s2_conn.last(messages.CHAT_MESSAGE), "私聊泄漏给了其他学生")
        # 发送者拿到回显（带 client_msg_id，便于替换「发送中」）
        echo = self.s1_conn.last(messages.CHAT_MESSAGE)
        self.assertIsNotNone(echo)
        self.assertEqual(echo["client_msg_id"], "cid-老师这题没听懂")

    def test_teacher_private_only_reaches_target(self):
        self.s1_conn.clear()
        self.s2_conn.clear()
        self._chat(self.teacher_conn, scope="private", to="S001", text="你来回答一下")

        self.assertIsNotNone(self.s1_conn.last(messages.CHAT_MESSAGE))
        self.assertIsNone(self.s2_conn.last(messages.CHAT_MESSAGE), "老师私聊串给了别人")

    def test_student_cannot_private_to_peer(self):
        self.s2_conn.clear()
        self._chat(self.s1_conn, scope="private", to="S002", text="把答案发我")
        error = self.s1_conn.last(messages.ERROR)
        self.assertIsNotNone(error)
        self.assertEqual(error["code"], E_ROLE_FORBIDDEN)
        self.assertIsNone(self.s2_conn.last(messages.CHAT_MESSAGE))

    def test_private_to_offline_student_rejected(self):
        self.server.rooms[ROOM].registry.get("S001").conn_state = CONN_DEAD
        self._chat(self.teacher_conn, scope="private", to="S001", text="在吗")
        error = self.teacher_conn.last(messages.ERROR)
        self.assertIsNotNone(error)
        self.assertEqual(error["code"], E_CHAT_TARGET_OFFLINE)

    def test_private_to_unknown_student_rejected(self):
        self._chat(self.teacher_conn, scope="private", to="S999", text="在吗")
        self.assertEqual(self.teacher_conn.last(messages.ERROR)["code"], E_BAD_REQUEST)

    # ------------------------------------------------------------------ 禁言
    def _mute(self, scope: str, student_id: str = "", muted: bool = True) -> None:
        self._send(
            self.teacher_conn,
            messages.CHAT_MUTE,
            scope=scope,
            student_id=student_id,
            muted=muted,
        )

    def test_mute_all_blocks_student_channel(self):
        self._mute("all", muted=True)
        self.s1_conn.clear()
        self._chat(self.s1_conn, text="还能说话吗")
        self.assertEqual(self.s1_conn.last(messages.ERROR)["code"], E_CHAT_MUTED)

    def test_mute_all_does_not_block_teacher_nor_private(self):
        self._mute("all", muted=True)
        self.teacher_conn.clear()
        self.s1_conn.clear()
        # 教师发频道消息不受禁言影响
        self._chat(self.teacher_conn, text="安静一下")
        self.assertIsNotNone(self.teacher_conn.last(messages.CHAT_MESSAGE))
        # 决策 3：禁言不封私聊
        self._chat(self.s1_conn, scope="private", text="老师我有个问题")
        self.assertIsNotNone(self.teacher_conn.last(messages.CHAT_MESSAGE))
        self.assertIsNone(self.s1_conn.last(messages.ERROR))

    def test_single_student_mute_only_affects_target(self):
        self._mute("student", student_id="S002", muted=True)
        self.s1_conn.clear()
        self._chat(self.s1_conn, text="我没被禁言")
        self.assertIsNone(self.s1_conn.last(messages.ERROR))

        self.s2_conn.clear()
        self._chat(self.s2_conn, text="我被禁言了")
        self.assertEqual(self.s2_conn.last(messages.ERROR)["code"], E_CHAT_MUTED)

    def test_only_teacher_can_mute(self):
        self._send(self.s1_conn, messages.CHAT_MUTE, scope="all", muted=True)
        self.assertEqual(self.s1_conn.last(messages.ERROR)["code"], E_ROLE_FORBIDDEN)

    def test_chat_state_pushed_to_students(self):
        self.s1_conn.clear()
        self._mute("all", muted=True)
        state = self.s1_conn.last(messages.CHAT_STATE)
        self.assertIsNotNone(state)
        self.assertTrue(state["mute_all"])
        self.assertTrue(state["muted"])

    # ------------------------------------------------------------------ LIVE 锁定
    def test_live_question_locks_student_channel(self):
        self._send(self.teacher_conn, messages.Q_START, qid="Q1", duration_s=60)
        self.s1_conn.clear()
        self._chat(self.s1_conn, text="答题中聊天")
        self.assertEqual(self.s1_conn.last(messages.ERROR)["code"], E_CHAT_MUTED)

        # 答题中老师仍可发言
        self.teacher_conn.clear()
        self._chat(self.teacher_conn, text="还有 30 秒")
        self.assertIsNotNone(self.teacher_conn.last(messages.CHAT_MESSAGE))

        # 答题中私聊仍放行
        self.s1_conn.clear()
        self._chat(self.s1_conn, scope="private", text="老师这题不会")
        self.assertIsNone(self.s1_conn.last(messages.ERROR))

        self._send(self.teacher_conn, messages.Q_CLOSE, qid="Q1")
        self.s1_conn.clear()
        self._chat(self.s1_conn, text="收卷后可以聊了")
        self.assertIsNone(self.s1_conn.last(messages.ERROR))

    # ------------------------------------------------------------------ 房间隔离
    def test_room_isolation_for_same_student_id(self):
        self.server._create_context(ROOM_B, "B 班")
        b_conn = RecordingConn(ROOM_B)
        self._join(b_conn, "S001", room_id=ROOM_B)
        b_teacher = RecordingConn(ROOM_B)
        self._join(b_teacher, "T02", messages.ROLE_TEACHER, room_id=ROOM_B)
        self.teacher_conn.clear()
        self.s1_conn.clear()
        b_conn.clear()
        b_teacher.clear()

        # 同一学号在 B 班私聊，只应投给 B 班老师，A 班老师不应收到
        self._chat(b_conn, scope="private", text="B 班的私聊", room_id=ROOM_B)
        self.assertIsNone(self.teacher_conn.last(messages.CHAT_MESSAGE), "跨房间私聊泄漏")
        self.assertIsNone(self.s1_conn.last(messages.CHAT_MESSAGE))
        self.assertIsNotNone(b_teacher.last(messages.CHAT_MESSAGE), "B 班老师没收到私聊")
        self.assertIsNotNone(b_conn.last(messages.CHAT_MESSAGE))

    # ------------------------------------------------------------------ 单教师
    def test_second_teacher_rejected(self):
        other = RecordingConn()
        other.room_id = ROOM
        with self.assertRaises(ProtocolError) as ctx:
            self.server._on_join(_join_msg("T02", messages.ROLE_TEACHER), other)
        self.assertEqual(ctx.exception.code, E_ROLE_FORBIDDEN)

    def test_same_teacher_reconnect_allowed(self):
        again = RecordingConn()
        again.room_id = ROOM
        # 同号 + 同 token：认领旧会话，不算「第二个老师」
        self.server._on_join(_join_msg("T01", messages.ROLE_TEACHER), again)
        self.assertIsNotNone(again.last(messages.WELCOME))

    # ------------------------------------------------------------------ 持久化
    def test_messages_persisted_and_seq_monotonic(self):
        self._chat(self.teacher_conn, text="第一条")
        self._chat(self.s1_conn, text="第二条")
        self._flush_db()

        recent = self.server.store.load_chat_recent(ROOM)
        self.assertEqual([item["text"] for item in recent], ["第一条", "第二条"])
        self.assertEqual([item["seq"] for item in recent], [1, 2])

        state = self.server.store.load_chat_state(ROOM)
        self.assertEqual(state["seq"], 2)

    def test_mute_persisted_and_restored(self):
        self._mute("all", muted=True)
        self._flush_db()
        state = self.server.store.load_chat_state(ROOM)
        self.assertTrue(state["mute_all"])

        # 用同一 DB 重启：禁言状态必须还在，否则老师重启后「静音」自动失效
        db_path = self.db_path
        self.server.shutdown()
        config = {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": ROOM, "title": "聊天测试房间"},
            "storage": {"path": str(db_path)},
            "chat": {"enabled": True},
            "questions": [
                {
                    "qid": "Q1",
                    "stem": "测试题 Q1",
                    "options": ["A", "B"],
                    "correct": "A",
                    "duration_s": 60,
                }
            ],
        }
        self.server = ClassLiveServer(config)
        self.assertTrue(self.server.rooms[ROOM].chat.mute_all)
        self.assertGreaterEqual(self.server.rooms[ROOM].chat.seq, 0)

    def test_archive_moves_chat_rows(self):
        self._chat(self.teacher_conn, text="要归档的消息")
        self._flush_db()
        archive_id = f"{ROOM}@archive-test-1"
        self.server.store.archive_room(ROOM, archive_id)

        archived = self.server.store.load_chat_recent(archive_id)
        self.assertEqual([item["text"] for item in archived], ["要归档的消息"])
        self.assertEqual(self.server.store.load_chat_recent(ROOM), [])

    # ------------------------------------------------------------------ 历史
    def test_history_result_contains_messages(self):
        self._chat(self.teacher_conn, text="历史一")
        self._chat(self.teacher_conn, text="历史二")
        self.s1_conn.clear()
        self._send(
            self.s1_conn,
            messages.CHAT_HISTORY,
            scope="room",
            peer_id="",
            limit=50,
        )
        result = self.s1_conn.last(messages.CHAT_HISTORY_RESULT)
        self.assertIsNotNone(result)
        self.assertEqual([item["text"] for item in result["messages"]], ["历史一", "历史二"])

    def test_student_history_private_scoped_to_self(self):
        self._chat(self.s1_conn, scope="private", text="S001 的私聊")
        self._chat(self.s2_conn, scope="private", text="S002 的私聊")
        self.s1_conn.clear()
        # 学生伪造 peer_id 也只能拿到自己的线程
        self._send(
            self.s1_conn,
            messages.CHAT_HISTORY,
            scope="private",
            peer_id="S002",
            limit=50,
        )
        result = self.s1_conn.last(messages.CHAT_HISTORY_RESULT)
        self.assertEqual([item["text"] for item in result["messages"]], ["S001 的私聊"])

    # ------------------------------------------------------------------ 校验
    def test_empty_text_rejected(self):
        self._send(
            self.s1_conn,
            messages.CHAT_SEND,
            scope="room",
            to="",
            text="   ",
            client_msg_id="cid-empty",
        )
        self.assertEqual(self.s1_conn.last(messages.ERROR)["code"], E_BAD_REQUEST)

    def test_overlong_text_rejected(self):
        self._send(
            self.s1_conn,
            messages.CHAT_SEND,
            scope="room",
            to="",
            text="x" * (messages.CHAT_MAX_CHARS + 1),
            client_msg_id="cid-long",
        )
        self.assertEqual(self.s1_conn.last(messages.ERROR)["code"], E_BAD_REQUEST)

    def test_mentions_filtered_to_room_members(self):
        self.s1_conn.clear()
        self._chat(
            self.teacher_conn,
            text="@S001 @S999 请看这道题",
            mentions=["S001", "S999"],
        )
        frame = self.s1_conn.last(messages.CHAT_MESSAGE)
        self.assertIsNotNone(frame)
        self.assertEqual(frame["mentions"], ["S001"], "不在本房间的 @ 必须被过滤")

    def test_welcome_carries_chat_state(self):
        conn = RecordingConn()
        self._mute("all", muted=True)
        self._join(conn, "S003")
        welcome = conn.last(messages.WELCOME)
        self.assertTrue(welcome["chat_enabled"])
        self.assertTrue(welcome["chat_mute_all"])
        self.assertTrue(welcome["chat_muted"])


class ChatObserverAllowlistTest(unittest.TestCase):
    """演示控制面板以 T02 旁路观测：它不能占「主讲老师」名额，也不能挡住真老师。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        config = {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": ROOM, "title": "旁路观测"},
            "storage": {"path": str(Path(self._tmp.name) / "allow.db")},
            "chat": {"enabled": True, "single_teacher_per_room": True, "extra_teacher_ids": ["T02"]},
            "questions": [
                {
                    "qid": "Q1",
                    "stem": "题",
                    "options": ["A", "B"],
                    "correct": "A",
                    "duration_s": 60,
                }
            ],
        }
        self.server = ClassLiveServer(config)

    def tearDown(self) -> None:
        self.server.shutdown()
        self._tmp.cleanup()

    def test_observer_does_not_block_real_teacher(self):
        observer = RecordingConn()
        observer.room_id = ROOM
        self.server._on_join(_join_msg("T02", messages.ROLE_TEACHER), observer)
        self.assertIsNotNone(observer.last(messages.WELCOME), "观测者被错误拒绝")

        teacher = RecordingConn()
        teacher.room_id = ROOM
        self.server._on_join(_join_msg("T01", messages.ROLE_TEACHER), teacher)
        self.assertIsNotNone(teacher.last(messages.WELCOME), "真老师被观测者挡住")

        another = RecordingConn()
        another.room_id = ROOM
        with self.assertRaises(ProtocolError) as ctx:
            self.server._on_join(_join_msg("T03", messages.ROLE_TEACHER), another)
        self.assertEqual(ctx.exception.code, E_ROLE_FORBIDDEN, "第三位老师仍应被拒绝")


if __name__ == "__main__":
    unittest.main()
