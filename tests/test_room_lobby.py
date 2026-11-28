"""v1.18 多房间：归属（创建者）、大厅房间列表推送、删除房间通知。"""

from __future__ import annotations

import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace

from protocol import messages
from protocol.errors import E_ROLE_FORBIDDEN, ProtocolError
from server.main import ClassLiveServer

ROOM = "demo-room"
_DEFAULT = object()


class RecordingConn:
    def __init__(self, room_id: str = ROOM) -> None:
        self.sent: list[dict] = []
        self.student_id: str | None = None
        self.session_id: str | None = None
        self.role: str | None = None
        self.room_id = room_id
        self.lobby = False
        self.closed = False

    def send(self, msg: dict) -> bool:
        self.sent.append(msg)
        return True

    def close(self) -> None:
        self.closed = True

    def types(self) -> list[str]:
        return [str(item.get("type")) for item in self.sent]

    def last(self, msg_type: str) -> dict | None:
        for item in reversed(self.sent):
            if item.get("type") == msg_type:
                return item
        return None


class RoomLobbyTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        config = {
            "server": {"host": "127.0.0.1", "port": 0},
            "timing": {},
            "room": {"room_id": ROOM, "title": "内置房间"},
            "storage": {"path": str(Path(self._tmp.name) / "test.db")},
            "questions": [
                {
                    "qid": "Q1",
                    "stem": "测试题 Q1",
                    "options": ["选项 A", "选项 B", "选项 C", "选项 D"],
                    "correct": "A",
                    "duration_s": 60,
                }
            ],
        }
        self.config = config
        self.server = ClassLiveServer(config)
        self.teacher_conn = RecordingConn()
        self.teacher_conn.role = messages.ROLE_TEACHER
        self.teacher_conn.student_id = "T01"
        self.server.rooms[ROOM].registry.bind(
            "T01", "tok-t", self.teacher_conn, role=messages.ROLE_TEACHER, nickname="张老师"
        )
        self.teacher = SimpleNamespace(
            role=messages.ROLE_TEACHER,
            student_id="T01",
            conn=self.teacher_conn,
            nickname="张老师",
        )

    def tearDown(self) -> None:
        self.server.shutdown()
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    def _admin(self, msg: dict, conn=None, session=_DEFAULT) -> None:
        # 显式传 None 表示「未 JOIN 的连接」，不能被默认教师会话顶掉
        self.server._on_room_admin(
            msg,
            self.teacher_conn if conn is None else conn,
            self.teacher if session is _DEFAULT else session,
        )

    def _create_room(self, room_id: str, title: str) -> None:
        self.teacher_conn.sent.clear()
        self._admin(messages.make(messages.ROOM_CREATE, room_id, title=title))
        created = self.teacher_conn.last(messages.ROOM_CREATED)
        self.assertIsNotNone(created, f"创建房间失败: {self.teacher_conn.sent}")

    # ------------------------------------------------------------------ 大厅
    def test_unjoined_student_can_fetch_room_list(self):
        """未 JOIN 的连接也能拉房间列表（学生端大厅），并被登记为订阅者。"""
        lobby = RecordingConn()
        lobby.closed = False
        self._admin(messages.make(messages.ROOM_LIST, ROOM), lobby, None)

        result = lobby.last(messages.ROOM_LIST_RESULT)
        self.assertIsNotNone(result, "未加入的连接没有拿到房间列表")
        rooms = result["rooms"]
        self.assertEqual([item["room_id"] for item in rooms], [ROOM])
        self.assertEqual(rooms[0]["owner_id"], "", "内置房间没有创建者")
        self.assertIn(lobby, self.server._lobby_conns, "大厅连接没有被登记")

    def test_room_list_pushes_on_create_and_delete(self):
        """房间创建/删除会实时推给大厅订阅连接。"""
        lobby = RecordingConn()
        self._admin(messages.make(messages.ROOM_LIST, ROOM), lobby, None)
        lobby.sent.clear()

        self._create_room("room-a", "第一节")
        pushed = lobby.last(messages.ROOM_LIST_RESULT)
        self.assertIsNotNone(pushed, "创建房间没有推送房间列表")
        self.assertIn("room-a", [item["room_id"] for item in pushed["rooms"]])

        lobby.sent.clear()
        self._admin(messages.make(messages.ROOM_CLOSE, "room-a"))
        pushed = lobby.last(messages.ROOM_LIST_RESULT)
        self.assertIsNotNone(pushed, "删除房间没有推送房间列表")
        self.assertNotIn("room-a", [item["room_id"] for item in pushed["rooms"]])

    def test_created_room_records_owner(self):
        self._create_room("room-b", "第二节")
        ctx = self.server.rooms["room-b"]
        self.assertEqual(ctx.owner_id, "T01")
        self.assertEqual(ctx.owner_name, "张老师")
        self.assertEqual(self.server.store.load_room_state("room-b")["owner_id"], "T01")

    # ------------------------------------------------------------------ 删除
    def test_only_owner_can_delete_created_room(self):
        """别人创建的房间删不掉。"""
        self._create_room("room-c", "第三节")
        other_conn = RecordingConn()
        self.server.rooms["room-c"].registry.bind(
            "T02", "tok-2", other_conn, role=messages.ROLE_TEACHER
        )
        other = SimpleNamespace(role=messages.ROLE_TEACHER, student_id="T02", conn=other_conn)
        with self.assertRaises(ProtocolError) as ctx:
            self._admin(messages.make(messages.ROOM_CLOSE, "room-c"), other_conn, other)
        self.assertEqual(ctx.exception.code, E_ROLE_FORBIDDEN)
        self.assertIn("room-c", self.server.rooms, "别人的房间被删掉了")

    def test_builtin_room_can_be_deleted_and_stays_deleted(self):
        """v1.19：内置房间（含默认房间）可删除，重启后不会被 config 重新建出来。"""
        self._admin(messages.make(messages.ROOM_CLOSE, ROOM))
        self.assertNotIn(ROOM, self.server.rooms, "内置房间没有被删除")

        restarted = ClassLiveServer(self.config)
        try:
            self.assertNotIn(ROOM, restarted.rooms, "内置房间重启后又复活了")
        finally:
            restarted.shutdown()

    def test_zero_rooms_allows_unjoined_teacher_to_create_first_room(self):
        """一间房都没有时，未 JOIN 的教师连接也能建第一间房（零房间引导）。"""
        self._admin(messages.make(messages.ROOM_CLOSE, ROOM))
        self.assertEqual(self.server.rooms, {})

        conn = RecordingConn()
        conn.room_id = ""
        msg = messages.make(
            messages.ROOM_CREATE,
            "first-room",
            title="第一间课堂",
            owner_id="T01",
            owner_name="张老师",
        )
        self.server._on_room_admin(msg, conn, None)

        created = conn.last(messages.ROOM_CREATED)
        self.assertIsNotNone(created, f"零房间时建不出房间: {conn.sent}")
        self.assertEqual(created["room_id"], "first-room")
        self.assertIn("first-room", self.server.rooms)
        self.assertEqual(self.server.rooms["first-room"].owner_id, "T01")

    def test_server_starts_with_zero_rooms(self):
        """v1.19：一间房都没有时服务端也能正常启动（启动路径不再硬依赖默认房间）。"""
        self._admin(messages.make(messages.ROOM_CLOSE, ROOM))
        restarted = ClassLiveServer(self.config)
        try:
            self.assertEqual(restarted.rooms, {})
            restarted.port = 0
            worker = threading.Thread(
                target=restarted.serve_forever, name="zero-room-serve", daemon=True
            )
            worker.start()
            for _ in range(30):
                if restarted._running:
                    break
                time.sleep(0.05)
            self.assertTrue(restarted._running, "零房间状态启动失败")
        finally:
            restarted.shutdown()

    def test_delete_notifies_students_inside(self):
        """房间被删除时，房间里的学生先收到 ROOM_CLOSED，再被断开。"""
        self._create_room("room-d", "第四节")
        student_conn = RecordingConn(room_id="room-d")
        self.server.rooms["room-d"].registry.bind("S001", "tok-s", student_conn)

        self._admin(messages.make(messages.ROOM_CLOSE, "room-d"))

        closed = student_conn.last(messages.ROOM_CLOSED)
        self.assertIsNotNone(closed, "房间里的学生没有收到 ROOM_CLOSED")
        self.assertEqual(closed["room_id"], "room-d")
        self.assertTrue(str(closed.get("archived_room_id") or ""))
        self.assertNotIn("room-d", self.server.rooms, "房间没有被删除")


class RoomCreateOptionalFieldsTest(unittest.TestCase):
    """v1.19 新增的可选字段不能被旧校验规则挡掉。"""

    def test_empty_token_and_owner_are_allowed(self):
        msg = messages.make(
            messages.ROOM_CREATE,
            "room-x",
            title="x",
            token="",
            owner_id="",
            owner_name="",
        )
        messages.validate(msg)  # 不抛即通过

    def test_teacher_online_must_be_bool(self):
        bad = messages.make(
            messages.STATS,
            ROOM,
            qid="",
            counts={},
            total=0,
            submitted=0,
            online=1,
            teacher_online="yes",
        )
        with self.assertRaises(ProtocolError):
            messages.validate(bad)

        ok = messages.make(
            messages.STATS,
            ROOM,
            qid="",
            counts={},
            total=0,
            submitted=0,
            online=1,
            teacher_online=False,
        )
        messages.validate(ok)


if __name__ == "__main__":
    unittest.main()
