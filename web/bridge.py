"""浏览器桥：HTTP 白名单静态 + cookie 会话 + WebSocket 桥接（学生端 / 教师端）。

职责边界：
- 静态文件只走显式白名单，绝不做目录遍历；
- 浏览器 WS ↔ 服务端 TCP 的搬运：复用 `NetClient`（JOIN/心跳/重连/framing 已在 W1~W3 验证）；
- 学生端（`/` + `/ws`，cookie `sid`）上行白名单 `JOIN / SUBMIT / RESYNC / PING`；
- 教师端（`/teacher` + `/ws/teacher`，cookie `tsid`）上行白名单
  `JOIN / Q_START / Q_BATCH / Q_CLOSE / ROOM_NEW / PING`；
- `room_id` 由桥注入（前端不传），避免漏字段导致服务端 `E_BAD_REQUEST`；
- 学生 `sid → WebSession` + `refs` 引用计数 + `grace_s`（默认 90s > 服务端 `dead_after_s=60`），
  刷新/切标签复用同一 `NetClient` 与 `session_id`；
- 教师会话共用一个 `TeacherHub`（单条 TCP JOIN），避免多个教师浏览器用同一 `teacher_id`
  互相顶号；`teacher.token` 非空时，浏览器必须先输入教师口令（`/api/teacher/login`）。

P0/P1 已补：服务端 STATS 合并、非阻塞有界发送、令牌桶限流、手写 HTTP/1.1（keep-alive/chunked）。
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import secrets
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import unquote, urlparse

from clients.net_client import NetClient
from protocol import messages
from protocol.errors import (
    E_AUTH_FAILED,
    E_BAD_REQUEST,
    E_RATE_LIMITED,
    E_ROLE_FORBIDDEN,
    E_ROOM_NOT_FOUND,
)

from web import ws
from web.http1 import HTTPServer, Request

PROJECT_ROOT = Path(__file__).resolve().parents[1]
STATIC_ROOT = Path(__file__).resolve().parent / "static"
DEFAULT_SESSION_DIR = PROJECT_ROOT / "data" / "web"
DEFAULT_ROOM_TITLE = "计算机网络实验课 · 课堂实时答题"

STUDENT_STATIC = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/index.html": ("index.html", "text/html; charset=utf-8"),
}
TEACHER_STATIC = {
    "/teacher": ("teacher.html", "text/html; charset=utf-8"),
    "/teacher.html": ("teacher.html", "text/html; charset=utf-8"),
}
STATIC_FILES = {**STUDENT_STATIC, **TEACHER_STATIC}

STUDENT_COOKIE = "sid"
TEACHER_COOKIE = "tsid"

UPSTREAM_ALLOWED = frozenset(
    {
        messages.JOIN,
        messages.SUBMIT,
        messages.RESYNC,
        messages.PING,
        # v1.23 聊天：学生可发频道/私聊消息、拉历史
        messages.CHAT_SEND,
        messages.CHAT_HISTORY,
    }
)
# 桥本地控制帧：不转发给服务端，而是由桥断开该学生的 TCP（服务端按 LEAVE 处理并广播在线人数）
LOCAL_LEAVE = "LEAVE"
# 桥本地控制帧：未加入课堂的学生端刷新大厅（房间列表），只回桥缓存，不打扰服务端
LOCAL_LOBBY = "LOBBY"
# 浏览器页关闭后等待重连的宽限：刷新/闪断通常 <1s 就回来；
# 超过该时间仍无页面占用，则主动断开学生 TCP，让服务端立即广播下线（而不是等 60s/90s 回收）。
STUDENT_CLOSE_GRACE_S = 5.0
# v1.19：教师关掉浏览器即视为退出房间（服务端立刻看到老师下线）。刷新通常 <1s，
# 因此给几秒宽限，避免每次 F5 都把老师判成掉线。
TEACHER_CLOSE_GRACE_S = 3.0
TEACHER_UPSTREAM_ALLOWED = frozenset(
    {
        messages.JOIN,
        messages.Q_START,
        messages.Q_BATCH,
        messages.Q_CLOSE,
        messages.Q_DEFINE,
        messages.Q_DELETE,
        messages.ROOM_NEW,
        messages.ROOM_LIST,
        messages.ROOM_CREATE,
        messages.ROOM_CLOSE,
        messages.PING,
        # v1.23 聊天：教师可发消息、禁言、拉任意会话历史
        messages.CHAT_SEND,
        messages.CHAT_MUTE,
        messages.CHAT_HISTORY,
    }
)
MAX_POST_BYTES = 4096

MAX_BROWSERS = 60
QUEUE_MAX = 64
RATE_PER_SECOND = 5.0
# 一次「提交全部答案」的合法突发：批量发题上限 20 题（Q_BATCH 与桥校验同口径）。
SUBMIT_BURST = 20.0
# 单会话所有消息合计的突发上限：给一批 SUBMIT 留余量，同时挡住轮换类型的刷屏。
GLOBAL_BURST = 30.0
GRACE_S = 90.0

log = logging.getLogger("classlive.bridge")


def _valid_sid(value: str) -> bool:
    return len(value) == 32 and all(ch in "0123456789abcdef" for ch in value)


class BrowserConn:
    """一条浏览器 WS：下行有界队列（满时优先丢最旧的 STATS）。"""

    def __init__(self, sock, sid: str = ""):
        self.ws = ws.WebSocket(sock)
        self.sid = sid
        self.closed = threading.Event()
        self._queue: list[dict] = []
        self._lock = threading.Lock()

    def put(self, msg: dict) -> None:
        with self._lock:
            if len(self._queue) >= QUEUE_MAX:
                for index, item in enumerate(self._queue):
                    if item.get("type") == messages.STATS:
                        del self._queue[index]
                        break
                else:
                    self._queue.pop(0)
            self._queue.append(msg)

    def drain(self, limit: int = 64) -> list[dict]:
        with self._lock:
            out, self._queue = self._queue[:limit], self._queue[limit:]
        return out


@dataclass
class WebSession:
    sid: str
    room_id: str
    student_id: str
    nickname: str
    token: str
    role: str = messages.ROLE_STUDENT
    # 教师端：`teacher.token` 非空时，浏览器必须先在 `/api/teacher/login` 输入口令
    authorized: bool = True
    client: NetClient | None = None
    refs: int = 0
    last_active: float = 0.0
    leave_at: float | None = None   # 最后一个页面关闭后的自动退出截止时间
    join_sent: bool = False
    session_id: str = ""
    # v1.19：本房间是否有老师在线的（WELCOME.teacher_online，随 SESSION 下发给学生页）
    teacher_online: bool = True
    last_q: dict | None = None
    # 批量发题：缓存整批 BATCH_STARTED（含已交 qid），供刷新/新标签页重放；
    # 单题时恒为 None（last_q 优先）。
    last_batch: dict | None = None
    submitted_qid: str = ""
    # B10：批次代次。BATCH_STARTED 自增，转发 SUBMIT 时记录该 qid 的代次；
    # ACK/DUP 只有与当前代次一致才推进当前批次，避免上一轮迟到确认串到新一轮。
    batch_gen: int = 0
    submit_gen: dict[str, int] = field(default_factory=dict)
    last_error: int = 0
    conns: list[BrowserConn] = field(default_factory=list)
    # RLock：`_ensure_client` 持锁 connect() 时，NetClient 会同步回调 `_on_tcp_state`
    # → `_broadcast` 再次取同一把锁，普通 Lock 会自锁死。
    lock: threading.RLock = field(default_factory=threading.RLock)
    # 令牌桶按消息类型分开：批量提交（SUBMIT）一次合法突发可达批大小上限，
    # 不能用全局 5 条/秒把「一次批量作答」误判成刷屏（S1）。
    _buckets: dict[str, tuple[float, float]] = field(default_factory=dict)

    def allow(self, msg_type: str = "") -> bool:
        """两级限流：先看全局总量，再看单类型额度。

        全局桶（30 条突发 / 5 条每秒）保留原有「单会话总速率」上限，防止靠轮换
        消息类型绕过限流；SUBMIT 单独给 20 条突发，匹配「提交本批全部答案」。
        """
        if not self._take("", GLOBAL_BURST):
            return False
        capacity = SUBMIT_BURST if msg_type == messages.SUBMIT else RATE_PER_SECOND
        return self._take(msg_type, capacity)

    def _take(self, key: str, capacity: float) -> bool:
        now = time.monotonic()
        tokens, stamp = self._buckets.get(key, (capacity, 0.0))
        if stamp:
            tokens = min(capacity, tokens + (now - stamp) * RATE_PER_SECOND)
        if tokens < 1.0:
            self._buckets[key] = (tokens, now)
            return False
        self._buckets[key] = (tokens - 1.0, now)
        return True


class TeacherHub:
    """教师端共享的**单条**服务端 TCP：所有教师浏览器标签共用，避免同号互踢。

    服务端按 `student_id` 维护会话，多个教师浏览器若各自 JOIN 同一个 teacher_id，
    后加入者会顶掉前者的连接（且 `NetClient` 自动重连后会反复互踢）。因此教师侧
    只保留一个 `NetClient`，并缓存下行快照供新标签页/刷新重放。
    """

    def __init__(self):
        self.lock = threading.RLock()
        self.client: NetClient | None = None
        self.joined = False
        self.session_id = ""
        self.last_welcome: dict | None = None
        self.last_q: dict | None = None
        self.last_batch: dict | None = None
        self.stats_by_qid: dict[str, dict] = {}
        self.closed_by_qid: dict[str, dict] = {}
        self.last_global_stats: dict | None = None
        self.last_active = time.monotonic()
        self._connecting = False

    def close(self) -> None:
        with self.lock:
            client, self.client = self.client, None
            self.joined = False
            self.session_id = ""
            self.last_welcome = None
            self.last_q = None
            self.last_batch = None
            self.stats_by_qid = {}
            self.closed_by_qid = {}
            self.last_global_stats = None
        if client is not None:
            client.close()


class Bridge:
    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 8080,
        server_host: str = "127.0.0.1",
        server_port: int = 9000,
        room_id: str = "demo-room",
        room_title: str = DEFAULT_ROOM_TITLE,
        session_dir: str | Path = DEFAULT_SESSION_DIR,
        grace_s: float = GRACE_S,
        student_close_grace_s: float = STUDENT_CLOSE_GRACE_S,
        teacher_close_grace_s: float = TEACHER_CLOSE_GRACE_S,
        heartbeat_s: int = 10,
        teacher_id: str = "T01-web",
        teacher_token: str = "",
        student_code: str = "",
    ):
        self.host = host
        self.port = int(port)
        self.server_host = server_host
        self.server_port = int(server_port)
        self.room_id = room_id
        self.room_title = room_title
        self.session_dir = Path(session_dir)
        self.grace_s = float(grace_s)
        self.student_close_grace_s = max(0.0, float(student_close_grace_s))
        self.teacher_close_grace_s = max(0.0, float(teacher_close_grace_s))
        self.heartbeat_s = heartbeat_s
        self.teacher_id = teacher_id[:64]
        self.teacher_token = str(teacher_token or "")
        # v1.24：可选课堂口令。网页端由桥统一携带（与桥同机部署），
        # 作用是挡住「直接连服务端端口、没有 config 的客户端」。
        self.student_code = str(student_code or "").strip()
        # v1.13：每个房间一条教师共享 TCP（`/teacher?room=B` 可切换教室）。
        self.teacher_hubs: dict[str, TeacherHub] = {}
        # v1.19：房间 → 「最后一个教师页面关闭」的时刻。超过 teacher_close_grace_s
        # 仍没人回来就断开 TCP，让服务端立即把老师判为离线。
        self._teacher_idle: dict[str, float] = {}

        self.sessions: dict[str, WebSession] = {}
        self._lock = threading.RLock()
        # 教师口令尝试计数（按 sid / 来源 IP），用于 /api/teacher/login 限速
        self._login_fails: dict[str, dict] = {}
        # v1.18 大厅：一条独立 TCP 只订阅房间列表，供「未加入课堂」的学生端展示与实时同步。
        # 用共享连接而不是每个页面一条，是因为房间列表与身份无关，且未加入的学生本来就没有 TCP。
        self._lobby_client: NetClient | None = None
        self._lobby_rooms: list[dict] = []
        self._lobby_started = False
        # 已预占的浏览器槽位：计数与占用在同一临界区完成，避免 MAX_BROWSERS 的 TOCTOU
        self._browser_slots = 0
        self._httpd: HTTPServer | None = None
        self._stop = threading.Event()

    # ------------------------------------------------------------------ life cycle
    def make_httpd(self) -> HTTPServer:
        self.session_dir.mkdir(parents=True, exist_ok=True)
        # P1-3：手写 HTTP/1.1（keep-alive / Content-Length / chunked），不再依赖 http.server。
        httpd = HTTPServer(
            self.host,
            self.port,
            self.handle_http,
            backlog=max(128, MAX_BROWSERS + 8),
        )
        httpd.bind()
        self._httpd = httpd
        self.port = int(httpd.port)
        return httpd

    def start_background(self) -> HTTPServer:
        httpd = self.make_httpd()
        threading.Thread(target=httpd.serve_forever, name="bridge-http", daemon=True).start()
        threading.Thread(target=self._reap_loop, name="bridge-reaper", daemon=True).start()
        self._start_lobby()
        return httpd

    def serve_forever(self) -> None:
        httpd = self.make_httpd()
        threading.Thread(target=self._reap_loop, name="bridge-reaper", daemon=True).start()
        self._start_lobby()
        try:
            httpd.serve_forever()
        finally:
            self.shutdown()

    def shutdown(self) -> None:
        self._stop.set()
        if self._httpd is not None:
            try:
                self._httpd.shutdown()
            except Exception:
                pass
            try:
                self._httpd.server_close()
            except Exception:
                pass
            self._httpd = None
        with self._lock:
            sessions = list(self.sessions.values())
            self.sessions.clear()
        for session in sessions:
            if session.client is not None:
                session.client.close()
        with self._lock:
            hubs = list(self.teacher_hubs.values())
            self.teacher_hubs.clear()
        for hub in hubs:
            hub.close()
        lobby, self._lobby_client = self._lobby_client, None
        if lobby is not None:
            lobby.close()

    # ------------------------------------------------------------------ lobby（v1.18）
    def _start_lobby(self) -> None:
        """启动大厅订阅线程：一条 TCP 拉房间列表，房间创建/删除时由服务端推送更新。"""
        if self._lobby_started:
            return
        self._lobby_started = True
        threading.Thread(target=self._lobby_loop, name="bridge-lobby", daemon=True).start()

    def _lobby_loop(self) -> None:
        while not self._stop.is_set():
            client = NetClient(
                self.server_host,
                self.server_port,
                self.room_id,
                heartbeat_s=self.heartbeat_s,
                auto_reconnect=False,
                on_message=self._on_lobby_message,
                on_state=lambda *_args: None,
            )
            self._lobby_client = client
            if client.connect():
                # 大厅连接不 JOIN（否则会被算成在线学生/教师），靠心跳保活 + 定期重拉
                client.start_heartbeat()
                client.send(messages.make(messages.ROOM_LIST, self.room_id))
            while not self._stop.wait(1.0):
                if not client.is_connected:
                    break
            client.close()
            self._lobby_client = None
            self._stop.wait(1.0)

    def _on_lobby_message(self, msg: dict) -> None:
        if msg.get("type") != messages.ROOM_LIST_RESULT:
            return
        rooms = msg.get("rooms")
        if not isinstance(rooms, list):
            return
        self._lobby_rooms = [item for item in rooms if isinstance(item, dict)]
        self._broadcast_rooms()

    def _rooms_payload(self) -> dict:
        return {"type": "ROOMS", "rooms": list(self._lobby_rooms)}

    def _room_title(self, room_id: str) -> str:
        """房间标题：默认房间用 config，其它房间查大厅列表缓存（查不到就退化成房间号）。"""
        if room_id == self.room_id:
            return self.room_title
        for row in self._lobby_rooms:
            if str(row.get("room_id") or "") == room_id:
                return str(row.get("title") or room_id)
        return room_id

    def _broadcast_rooms(self) -> None:
        """房间列表只推给「还没加入课堂」的学生页面。"""
        with self._lock:
            targets = [
                session
                for session in self.sessions.values()
                if session.role == messages.ROLE_STUDENT and not session.join_sent
            ]
        payload = self._rooms_payload()
        for session in targets:
            self._broadcast(session, payload)

    def _reap_loop(self) -> None:
        while not self._stop.wait(0.2):
            now = time.monotonic()
            stale: list[WebSession] = []
            auto_leave: list[WebSession] = []
            with self._lock:
                for sid, session in list(self.sessions.items()):
                    if (
                        session.role == messages.ROLE_STUDENT
                        and session.refs <= 0
                        and session.leave_at is not None
                        and now >= session.leave_at
                    ):
                        # 浏览器页面已关闭且宽限期内没有重连：自动退出房间
                        session.leave_at = None
                        auto_leave.append(session)
                        continue
                    if session.refs <= 0 and now - session.last_active >= self.grace_s:
                        stale.append(session)
                        self.sessions.pop(sid, None)
            for session in auto_leave:
                with session.lock:
                    if session.refs > 0 or session.client is None:
                        continue   # 宽限期最后一刻页面重连/已主动退出，不再重复处理
                log.info("学生页面关闭，自动退出房间 sid=%s", session.sid[:8])
                self._leave_session(session)
            for session in stale:
                log.info("回收闲置会话 sid=%s", session.sid[:8])
                if session.client is not None:
                    session.client.close()
                    session.client = None
                # 教师会话同样落盘（room_id 用于「重开回到上次房间」），不回收会在
                # data/web 里越积越多，且带着过期的房间号。
                self._drop_session_file(session.sid)
            # 教师端共享 TCP：没有任何教师浏览器占用且空闲超时后断开，避免长期挂着。
            # v1.19：关闭浏览器 = 退出房间，宽限期（默认 3s）一过就断开 TCP，
            # 服务端立刻广播「老师不在线」；刷新页面在宽限内回来则不受影响。
            for room_id, hub in list(self.teacher_hubs.items()):
                with self._lock:
                    teacher_active = any(
                        session.role == messages.ROLE_TEACHER
                        and session.room_id == room_id
                        and session.refs > 0
                        for session in self.sessions.values()
                    )
                    if teacher_active:
                        self._teacher_idle.pop(room_id, None)
                    idle_since = self._teacher_idle.get(room_id)
                if teacher_active:
                    continue
                if idle_since is None:
                    with self._lock:
                        self._teacher_idle.setdefault(room_id, now)
                    continue
                if now - idle_since >= self.teacher_close_grace_s:
                    log.info("教师页面已关闭，自动退出房间 room=%s", room_id)
                    hub.close()
                    with self._lock:
                        self._teacher_idle.pop(room_id, None)

    # ------------------------------------------------------------------ HTTP
    def handle_http(self, req: Request) -> None:
        parsed = urlparse(req.path)
        path = parsed.path
        if ".." in path or "\x00" in path:
            self._send_text(req, 403, "forbidden")
            return
        if req.command == "POST":
            if path == "/api/teacher/login":
                self._handle_teacher_login(req)
            else:
                self._send_text(req, 405, "method not allowed")
            return
        if path in ("/ws", "/ws/"):
            self._handle_ws(req, messages.ROLE_STUDENT)
            return
        if path in ("/ws/teacher", "/ws/teacher/"):
            self._handle_ws(req, messages.ROLE_TEACHER)
            return
        if path == "/healthz":
            self._send_json(req, 200, self._health())
            return
        if path == "/api/session":
            self._send_json(req, 200, self._api_session(req))
            return
        if path == "/api/teacher/session":
            self._send_json(req, 200, self._api_teacher_session(req), self._teacher_cookie_headers(req))
            return
        if path in STATIC_FILES:
            name, content_type = STATIC_FILES[path]
            body = self._static_body(name)
            if body is None:
                self._send_text(req, 404, "not found")
                return
            headers = self._cookie_headers(req, path)
            self._send_bytes(req, 200, content_type, body, headers)
            return
        self._send_text(req, 404, "not found")

    def _health(self) -> dict:
        with self._lock:
            browsers = sum(len(session.conns) for session in self.sessions.values())
            tcp = any(
                session.client is not None and session.client.is_connected
                for session in self.sessions.values()
            )
            hubs = list(self.teacher_hubs.values())
        teacher = any(hub.client is not None and hub.client.is_connected for hub in hubs)
        return {"ok": True, "tcp_connected": tcp or teacher, "browsers": browsers}

    def _hub(self, room_id: str) -> TeacherHub:
        """按房间懒加载教师共享 TCP；每个房间独立，互不顶号。"""
        with self._lock:
            hub = self.teacher_hubs.get(room_id)
            if hub is None:
                hub = TeacherHub()
                self.teacher_hubs[room_id] = hub
            return hub

    @property
    def teacher_hub(self) -> TeacherHub:
        """兼容单房间调用方（旧测试 / 脚本）：默认房间的教师 hub。"""
        return self._hub(self.room_id)

    @staticmethod
    def _query_room(req: Request, default: str) -> str:
        """`?room=<id>` 选教室；非法值回落到默认房间。"""
        query = urlparse(req.path).query
        for part in query.split("&"):
            key, _, value = part.partition("=")
            if key == "room":
                value = unquote(value)
                if messages.valid_room_id(value):
                    return value
                break
        return default

    @staticmethod
    def _tab_param(req: Request) -> str:
        """`?t=` 标签页 id（8 位十六进制）：只用于派生学生会话，非法值直接忽略。"""
        query = urlparse(req.path).query
        for part in query.split("&"):
            key, _, value = part.partition("=")
            if key == "t":
                value = unquote(value).strip().lower()
                if len(value) == 8 and all(ch in "0123456789abcdef" for ch in value):
                    return value
                break
        return ""

    def _effective_sid(self, req: Request, sid: str, role: str) -> str:
        """v1.26：学生按「Cookie 会话 + 标签页 id」派生独立会话。

        Cookie `sid` 是 HttpOnly 且被同一浏览器的所有标签页共享，两个标签页会复用同一个
        WebSession，服务端只会看到一个学生。`t` 存在 sessionStorage（刷新不变、新标签页不同），
        这里把 `(sid, t)` 哈希成 32 位十六进制当会话键：仍然必须持有原 Cookie 才能推出同一个
        sid，没有扩大会话劫持面。
        """
        if role != messages.ROLE_STUDENT:
            return sid
        tab = self._tab_param(req)
        if not tab:
            return sid
        return hashlib.sha256(f"{sid}:{tab}".encode("utf-8")).hexdigest()[:32]

    def _api_teacher_session(self, req: Request) -> dict:
        sid = self._request_sid(req, TEACHER_COOKIE)
        session = self._get_session(sid, messages.ROLE_TEACHER) if _valid_sid(sid) else None
        room_id = session.room_id if session is not None else self._query_room(req, self.room_id)
        hub = self._hub(room_id)
        return {
            "room_id": room_id,
            "room_title": self._room_title(room_id),
            "teacher_id": self.teacher_id,
            "required": bool(self.teacher_token),
            # 没有会话时不能视为已授权：否则页面会跳过口令直接连 WS（随后被 403）。
            "authorized": bool(session.authorized) if session is not None else not self.teacher_token,
            "joined": hub.joined,
        }

    def _handle_teacher_login(self, req: Request) -> None:
        # 只校验「带 Origin 的跨站请求」：浏览器的同源 POST 一定带 Origin；
        # 命令行/测试没有 Origin 头，直接放行（它们本来就没有 cookie 之外的权限）。
        headers = {key.lower(): value for key, value in req.headers.items()}
        origin = headers.get("origin", "")
        if origin and not self._origin_ok(origin, headers.get("host", "")):
            log.warning("拒绝口令登录：跨站来源 Origin=%s", origin)
            self._send_text(req, 403, "origin not allowed")
            return
        sid = self._request_sid(req, TEACHER_COOKIE)
        if not _valid_sid(sid):
            self._send_text(req, 403, "missing tsid cookie, GET /teacher first")
            return
        session = self._get_session(sid, messages.ROLE_TEACHER)
        if session is None:
            self._send_text(req, 403, "session role mismatch")
            return
        # v1.23：口令校验必须限速。此前该端点可无限次尝试，6 位数字口令几分钟即可穷举。
        wait = self._login_blocked_for(sid, req)
        if wait > 0:
            log.warning("教师端口令尝试过于频繁 sid=%s wait=%.1fs", sid[:8], wait)
            self._send_json(
                req,
                429,
                {"ok": False, "msg": f"尝试过于频繁，请 {int(wait) + 1} 秒后再试"},
                extra=[f"Retry-After: {int(wait) + 1}"],
            )
            return
        payload = self._read_json_body(req)
        if payload is None:
            self._send_json(req, 400, {"ok": False, "msg": "请求体必须是 JSON 对象"})
            return
        code = str(payload.get("code") or "")
        if not self.teacher_token or secrets.compare_digest(code, self.teacher_token):
            session.authorized = True
            session.last_active = time.monotonic()
            self._clear_login_fails(sid, req)
            self._send_json(req, 200, {"ok": True})
            return
        self._note_login_failure(sid, req)
        log.warning("教师端口令校验失败 sid=%s", sid[:8])
        self._send_json(req, 403, {"ok": False, "msg": "教师口令错误"})

    # ------------------------------------------------------------------ 登录限速
    LOGIN_MAX_FAILS = 5
    LOGIN_WINDOW_S = 60.0
    LOGIN_LOCK_S = 30.0

    def _login_keys(self, sid: str, req: Request) -> tuple[str, str]:
        host = ""
        try:
            peer = req.connection.getpeername()
            host = str(peer[0])
        except (AttributeError, IndexError, OSError):
            host = ""
        return f"sid:{sid}", f"ip:{host}"

    def _login_state(self, key: str) -> dict:
        return self._login_fails.setdefault(key, {"fails": 0, "first": 0.0, "blocked_until": 0.0})

    def _login_blocked_for(self, sid: str, req: Request) -> float:
        now = time.monotonic()
        with self._lock:
            state = max(
                (self._login_state(key) for key in self._login_keys(sid, req)),
                key=lambda item: item["blocked_until"],
            )
            return max(0.0, state["blocked_until"] - now)

    def _note_login_failure(self, sid: str, req: Request) -> None:
        now = time.monotonic()
        with self._lock:
            for key in self._login_keys(sid, req):
                state = self._login_state(key)
                if now - state["first"] > self.LOGIN_WINDOW_S:
                    state["fails"] = 0
                    state["first"] = now
                state["fails"] += 1
                if state["fails"] >= self.LOGIN_MAX_FAILS:
                    state["blocked_until"] = now + self.LOGIN_LOCK_S
                    state["fails"] = 0
                    state["first"] = now

    def _clear_login_fails(self, sid: str, req: Request) -> None:
        with self._lock:
            for key in self._login_keys(sid, req):
                self._login_fails.pop(key, None)

    @staticmethod
    def _read_json_body(req: Request) -> dict | None:
        try:
            length = int(req.headers.get("Content-Length", "0"))
        except ValueError:
            return None
        if not 0 < length <= MAX_POST_BYTES:
            return None
        body = req.rfile.read(length)
        try:
            data = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None
        return data if isinstance(data, dict) else None

    def _cookie_headers(self, req: Request, path: str) -> list[str]:
        cookie = TEACHER_COOKIE if path in TEACHER_STATIC else STUDENT_COOKIE
        if _valid_sid(self._request_sid(req, cookie)):
            return []
        return [f"Set-Cookie: {cookie}={secrets.token_hex(16)}; HttpOnly; SameSite=Strict; Path=/; Max-Age=86400"]

    def _teacher_cookie_headers(self, req: Request) -> list[str]:
        return self._cookie_headers(req, "/teacher")

    def _api_session(self, req: Request) -> dict:
        sid = self._request_sid(req)
        if _valid_sid(sid):
            sid = self._effective_sid(req, sid, messages.ROLE_STUDENT)
        session = self._get_session(sid) if _valid_sid(sid) else None
        room_id = session.room_id if session is not None else self._query_room(req, self.room_id)
        last_q = session.last_q if session else None
        batch = session.last_batch if session else None
        submitted_qids: list[str] = []
        if batch is not None:
            # 批量题：返回第一道未答题的题面，口径与 WS 回放一致
            submitted_qids = [str(item) for item in batch.get("submitted_qids") or []]
            questions = batch.get("questions") or []
            current = next(
                (item for item in questions if str(item.get("qid")) not in submitted_qids),
                questions[-1] if questions else None,
            )
            deadline_ts = batch.get("deadline_ts", 0)
        else:
            current = last_q
            deadline_ts = (last_q or {}).get("deadline_ts", 0)
        qid = (current or {}).get("qid", "")
        submitted_qid = session.submitted_qid if session else ""
        return {
            "room_id": room_id,
            "room_title": self._room_title(room_id),
            "student_id": session.student_id if session else "",
            "nickname": session.nickname if session else "",
            "joined": bool(session and session.join_sent),
            "qid": qid,
            "type": (current or {}).get("qtype", ""),
            "stem": (current or {}).get("stem", ""),
            "options": (current or {}).get("options", []),
            "deadline_ts": deadline_ts,
            # 桥内已知的真实提交态：只对「当前题」判定，避免把上一题的 ACK 记到新题上。
            "submitted": bool(qid and (qid in submitted_qids or submitted_qid == qid)),
            "submitted_qid": submitted_qid,
            "submitted_qids": submitted_qids,
            "qids": [str(item.get("qid")) for item in (batch or {}).get("questions") or []],
        }

    @staticmethod
    def _static_body(name: str) -> bytes | None:
        path = STATIC_ROOT / name
        try:
            return path.read_bytes()
        except OSError:
            return None

    @staticmethod
    def _request_sid(req: Request, cookie: str = STUDENT_COOKIE) -> str:
        """只认 Cookie：URL query 里的 `?sid=` 会让攻击者借一个已知 sid 复用他人会话。"""
        for part in req.headers.get("Cookie", "").split(";"):
            key, _, value = part.strip().partition("=")
            if key == cookie:
                return value.strip()
        return ""

    @staticmethod
    def _send_text(req: Request, code: int, body: str, extra: list[str] | None = None) -> None:
        Bridge._send_bytes(req, code, "text/plain; charset=utf-8", body.encode("utf-8"), extra)

    @staticmethod
    def _reject_ws(req: Request, code: int, body: str) -> None:
        """拒绝 WebSocket 握手：G6——必须立即关闭 TCP，否则 keep-alive 下空闲连接
        会一直占用 HTTP 线程（`protocol_version=HTTP/1.1` 默认长连接）。"""
        req.close_connection = True
        Bridge._send_bytes(
            req,
            code,
            "text/plain; charset=utf-8",
            body.encode("utf-8"),
            ["Connection: close"],
        )

    def _send_json(
        self,
        req: Request,
        code: int,
        obj: dict,
        extra: list[str] | None = None,
    ) -> None:
        body = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._send_bytes(req, code, "application/json; charset=utf-8", body, extra)

    @staticmethod
    def _send_bytes(
        req: Request,
        code: int,
        content_type: str,
        body: bytes,
        extra: list[str] | None = None,
    ) -> None:
        req.send_response(code)
        req.send_header("Content-Type", content_type)
        req.send_header("Content-Length", str(len(body)))
        req.send_header("Cache-Control", "no-cache")
        for line in extra or []:
            key, _, value = line.partition(":")
            req.send_header(key.strip(), value.strip())
        req.end_headers()
        try:
            req.wfile.write(body)
        except OSError:
            pass

    # ------------------------------------------------------------------ WebSocket
    def _origin_ok(self, origin: str, host_header: str = "") -> bool:
        if not origin:
            return False
        parsed = urlparse(origin)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            return False
        if self.host == "0.0.0.0":
            # 绑定全网卡时不能只看端口：必须与本次请求的 Host 同源，
            # 否则任意站点（http://attacker.com:<同端口>）都能跨站连上 WS。
            return parsed.netloc.lower() == (host_header or "").strip().lower()
        allowed = {
            f"http://{self.host}:{self.port}",
            f"http://127.0.0.1:{self.port}",
            f"http://localhost:{self.port}",
        }
        return origin in allowed

    def _handle_ws(self, req: Request, role: str = messages.ROLE_STUDENT) -> None:
        headers = {key.lower(): value for key, value in req.headers.items()}
        origin = headers.get("origin", "")
        if not self._origin_ok(origin, headers.get("host", "")):
            log.warning("拒绝 WebSocket Origin=%s Host=%s", origin or "-", headers.get("host", "-"))
            self._reject_ws(req, 403, "origin rejected")
            return
        try:
            key = ws.parse_handshake(headers)
        except ws.WSHandshakeError as exc:
            self._reject_ws(req, exc.status, exc.reason)
            return
        cookie = TEACHER_COOKIE if role == messages.ROLE_TEACHER else STUDENT_COOKIE
        sid = self._request_sid(req, cookie)
        if _valid_sid(sid):
            sid = self._effective_sid(req, sid, role)
        if not _valid_sid(sid):
            self._reject_ws(
                req, 403, f"missing {cookie} cookie, GET /{'teacher' if role == messages.ROLE_TEACHER else ''} first"
            )
            return
        session = self._get_session(sid, role, room_id=self._query_room(req, self.room_id))
        if session is None:
            # G7：会话与端点角色不一致（教师 tsid 当 sid、学生 sid 连 /ws/teacher）一律拒绝
            log.warning("拒绝 WebSocket：sid 角色与会话不符 role=%s sid=%s", role, sid[:8])
            self._reject_ws(req, 403, "session role mismatch")
            return
        if role == messages.ROLE_TEACHER and not session.authorized:
            self._reject_ws(req, 403, "teacher auth required")
            return
        # 计数与预占在同一临界区完成：先检查再 append 会留下并发超限的窗口
        with self._lock:
            if self._browser_slots >= MAX_BROWSERS:
                reserved = False
            else:
                self._browser_slots += 1
                reserved = True
        if not reserved:
            self._reject_ws(req, 503, "too many browsers")
            return

        try:
            sock = req.connection
            try:
                sock.sendall(ws.build_response(key))
            except OSError:
                return
            req.close_connection = True  # 之后由 WS 循环独占该 socket
            req.hijacked = True  # 手写 HTTP 层不得再写任何响应字节

            conn = BrowserConn(sock, sid)
            with session.lock:
                session.conns.append(conn)
                session.refs += 1
                session.leave_at = None   # 页面回来了，取消待执行的自动退出
                session.last_active = time.monotonic()
            if role == messages.ROLE_TEACHER:
                # 老师页面（重新）打开：撤销「关闭即退出房间」的倒计时
                with self._lock:
                    self._teacher_idle.pop(session.room_id, None)
            self._ws_loop(conn, session)
        finally:
            with self._lock:
                self._browser_slots = max(0, self._browser_slots - 1)

    def _ws_loop(self, conn: BrowserConn, session: WebSession) -> None:
        try:
            hub = self._hub(session.room_id) if session.role == messages.ROLE_TEACHER else None
            tcp_ok = (
                hub.client is not None and hub.client.is_connected
                if hub is not None
                else bool(session.client and session.client.is_connected)
            )
            conn.ws.send_json(
                {
                    "type": "BRIDGE_STATE",
                    "event": "ws_open",
                    "room_id": session.room_id,
                    "role": session.role,
                    "tcp_connected": tcp_ok,
                }
            )
            if session.role == messages.ROLE_TEACHER:
                self._send_teacher_snapshot(conn, session)
            else:
                self._send_snapshot(conn, session)
            while not conn.closed.is_set() and not self._stop.is_set():
                frame = conn.ws.recv_json()
                if frame is not None:
                    self._handle_upstream(conn, session, frame)
                for msg in conn.drain():
                    if not conn.ws.send_json(msg):
                        return
        except ws.WSClosed:
            pass
        except ws.WSProtocolError as exc:
            log.info("WS 协议错误 sid=%s: %s", session.sid[:8], exc.reason)
            # 按 ws.py 的契约回 close 帧后再断开，别让对端只看到 TCP 被掐
            try:
                conn.ws.close(exc.code, exc.reason)
            except Exception:  # noqa: BLE001 - 关闭阶段任何异常都不应影响清理
                pass
        except OSError as exc:
            log.debug("WS 断开 sid=%s: %s", session.sid[:8], exc)
        finally:
            conn.closed.set()
            teacher_gone = False
            with session.lock:
                if conn in session.conns:
                    session.conns.remove(conn)
                session.refs = max(0, session.refs - 1)
                session.last_active = time.monotonic()
                if (
                    session.role == messages.ROLE_STUDENT
                    and session.refs == 0
                    and session.client is not None
                ):
                    session.leave_at = session.last_active + self.student_close_grace_s
                teacher_gone = session.role == messages.ROLE_TEACHER and session.refs == 0
            if teacher_gone:
                # v1.19：教师页面全部关闭 → 交给回收线程在宽限期后断开共享 TCP
                with self._lock:
                    self._teacher_idle.setdefault(session.room_id, session.last_active)
            try:
                conn.ws.sock.close()
            except OSError:
                pass

    def _send_snapshot(self, conn: BrowserConn, session: WebSession) -> None:
        """WS 建连后的第一帧：**总是 `SESSION`，不是 `WELCOME`**。

        契约（集成方容易踩坑的点）：
        - 桥自己维护 `WebSession`，所以重复连上时下游拿到的是一份快照；
        - 已加入课堂的会话 `joined=true`，随后补发缓存的题目/批次（`_replay_payload`）；
        - 未加入课堂的会话 `joined=false`，随后补发房间列表（大厅）。
        `WELCOME` 只在服务端真正回 JOIN_ACK 时才由桥转发，因此「等 WELCOME 才认为连上」
        的客户端在「刷新/重连」路径会一直等不到——应当以 `SESSION.joined` 为准。
        """
        conn.put(
            {
                "type": "SESSION",
                "ok": True,
                "room_id": session.room_id,
                "room_title": self._room_title(session.room_id),
                "student_id": session.student_id,
                "nickname": session.nickname,
                "joined": session.join_sent,
                "session_id": session.session_id,
            }
        )
        # 未加入课堂的学生：顺手给出当前房间列表，页面首屏就能渲染大厅
        if not session.join_sent:
            conn.put(self._rooms_payload())
        cached = self._replay_payload(session)
        if cached is not None:
            conn.put(cached)

    @staticmethod
    def _replay_payload(session: WebSession) -> dict | None:
        """重放缓存题面时把 `server_ts` 刷成「现在」：否则前端会按原始发题时刻
        重新计算倒计时，刷新后倒计时从满格重来（deadline_ts 是绝对值，不受影响）。"""
        cached = session.last_batch if session.last_batch is not None else session.last_q
        if cached is None:
            return None
        return dict(cached, server_ts=messages.now_ts())

    # ------------------------------------------------------------------ teacher
    def _teacher_session_payload(self, room_id: str) -> dict:
        hub = self._hub(room_id)
        return {
            "type": "SESSION",
            "ok": True,
            "role": messages.ROLE_TEACHER,
            "room_id": room_id,
            "room_title": self._room_title(room_id),
            "teacher_id": self.teacher_id,
            "joined": hub.joined,
            "session_id": hub.session_id,
        }

    def _send_teacher_snapshot(self, conn: BrowserConn, session: WebSession) -> None:
        conn.put(self._teacher_session_payload(session.room_id))
        for msg in self._teacher_replay(session.room_id):
            conn.put(msg)

    def _teacher_replay(self, room_id: str) -> list[dict]:
        hub = self._hub(room_id)
        with hub.lock:
            # A2：TCP 未连上时不得重放缓存快照。否则页面刚收到 SESSION{joined:false}
            # 就被旧 WELCOME 覆盖成「已加入」，还会显示过期的 LIVE/CLOSED 状态。
            if not hub.joined:
                return []
            out: list[dict] = []
            if hub.last_welcome is not None:
                out.append(dict(hub.last_welcome, server_ts=messages.now_ts(), replay=True))
            live = hub.last_batch if hub.last_batch is not None else hub.last_q
            if live is not None:
                out.append(dict(live, server_ts=messages.now_ts(), replay=True))
            out.extend(dict(msg, replay=True) for msg in hub.stats_by_qid.values())
            out.extend(dict(msg, replay=True) for msg in hub.closed_by_qid.values())
            # 全局 STATS（qid=""）最后发送：它携带最新的在线人数与名单，
            # 不能被旧题 STATS 里的历史 online 覆盖（老师刷新页面后最易踩到）。
            if hub.last_global_stats is not None:
                out.append(dict(hub.last_global_stats, replay=True))
            return out

    def _teacher_conns(self, room_id: str) -> list[BrowserConn]:
        with self._lock:
            sessions = [
                s
                for s in self.sessions.values()
                if s.role == messages.ROLE_TEACHER and s.room_id == room_id
            ]
        conns: list[BrowserConn] = []
        for session in sessions:
            with session.lock:
                conns.extend(session.conns)
        return conns

    def _teacher_broadcast(self, room_id: str, msg: dict) -> None:
        for conn in self._teacher_conns(room_id):
            conn.put(msg)

    def _ensure_teacher_client(self, room_id: str) -> NetClient | None:
        hub = self._hub(room_id)
        with hub.lock:
            if hub.client is not None and hub.client.is_connected:
                return hub.client
            if hub._connecting:
                return None
            hub._connecting = True
        client = NetClient(
            self.server_host,
            self.server_port,
            room_id,
            heartbeat_s=self.heartbeat_s,
            on_message=lambda msg, r=room_id: self._on_teacher_message(r, msg),
            on_state=lambda event, detail, r=room_id: self._on_teacher_state(r, event, detail),
        )
        try:
            ok = client.connect()
        finally:
            with hub.lock:
                hub._connecting = False
                if ok:
                    hub.client = client
        if not ok:
            return None
        client.join(
            self.teacher_id,
            "老师",
            messages.ROLE_TEACHER,
            token=self.teacher_token or None,
        )
        return client

    def _on_teacher_state(self, room_id: str, event: str, detail: str) -> None:
        hub = self._hub(room_id)
        if event in ("disconnected", "connect_failed", "closed"):
            with hub.lock:
                hub.joined = False
        self._teacher_broadcast(
            room_id,
            {
                "type": "BRIDGE_STATE",
                "event": event,
                "detail": detail,
                "room_id": room_id,
                "role": messages.ROLE_TEACHER,
                "tcp_connected": bool(hub.client and hub.client.is_connected),
            },
        )

    def _on_teacher_message(self, room_id: str, msg: dict) -> None:
        hub = self._hub(room_id)
        msg_type = msg.get("type")
        hub.last_active = time.monotonic()
        with hub.lock:
            if msg_type == messages.WELCOME:
                hub.joined = True
                hub.session_id = str(msg.get("session_id", ""))
                hub.last_welcome = msg
                # WELCOME 是服务端权威快照：随后会补发当前 LIVE 题与所有非 DRAFT 题的
                # STATS，因此旧缓存先清空，避免服务端重启/新建课堂后展示过期统计。
                hub.last_q = None
                hub.last_batch = None
                hub.stats_by_qid = {}
                hub.closed_by_qid = {}
                hub.last_global_stats = None
            elif msg_type == messages.Q_STARTED:
                hub.last_q = msg
                hub.last_batch = None
            elif msg_type == messages.BATCH_STARTED:
                hub.last_batch = msg
                hub.last_q = None
            elif msg_type == messages.Q_CLOSED:
                qid = str(msg.get("qid") or "")
                if qid:
                    hub.closed_by_qid[qid] = msg
                hub.last_q = None
                hub.last_batch = None
            elif msg_type == messages.STATS:
                qid = str(msg.get("qid") or "")
                if qid:
                    hub.stats_by_qid[qid] = msg
                else:
                    # 无题号的全局 STATS 只用于刷新在线人数/名单，必须缓存，
                    # 否则老师刷新页面或新开标签时会一直显示「在线 0」。
                    hub.last_global_stats = msg
            elif msg_type == messages.Q_DEFINED:
                # 教师端题目条由 WELCOME.questions 驱动：增量消息只补状态，重放时仍以
                # 最新 WELCOME 为准；这里把新题并入快照，避免刷新后题目条回退。
                if hub.last_welcome is not None:
                    questions = [
                        item
                        for item in hub.last_welcome.get("questions") or []
                        if str(item.get("qid")) != str(msg.get("qid"))
                    ]
                    questions.append({
                        key: msg.get(key)
                        for key in ("qid", "qtype", "stem", "options", "correct", "accept", "duration_s", "state")
                        if msg.get(key) is not None
                    })
                    hub.last_welcome = dict(hub.last_welcome, questions=questions)
            elif msg_type == messages.Q_REMOVED:
                if hub.last_welcome is not None:
                    qid = str(msg.get("qid") or "")
                    hub.last_welcome = dict(
                        hub.last_welcome,
                        questions=[
                            item
                            for item in hub.last_welcome.get("questions") or []
                            if str(item.get("qid")) != qid
                        ],
                    )
                hub.stats_by_qid.pop(str(msg.get("qid") or ""), None)
                hub.closed_by_qid.pop(str(msg.get("qid") or ""), None)
            elif msg_type == messages.ROOM_RESET:
                hub.last_welcome = (
                    dict(
                        hub.last_welcome,
                        room_state=msg.get("room_state"),
                        # 归档后服务端不再有「上一轮进度」：重放缓存若保留 restored=true，
                        # 新开教师页面会再次误问「继续上次课堂」，这里同步清掉。
                        restored=False,
                        last_qid="",
                        questions=[
                            dict(item, state="DRAFT")
                            for item in hub.last_welcome.get("questions") or []
                        ],
                    )
                    if hub.last_welcome is not None
                    else None
                )
                hub.last_q = None
                hub.last_batch = None
                hub.stats_by_qid = {}
                hub.closed_by_qid = {}
        if msg_type == messages.ROOM_CLOSED and str(msg.get("room_id") or "") == room_id:
            # 本房间被删：服务端随后会断开所有连接。这里主动停掉共享 TCP，
            # 否则 NetClient 的自动重连会一直 JOIN 一个已经不存在的房间。
            self._teacher_broadcast(room_id, msg)
            hub.close()
            with self._lock:
                self._teacher_idle.pop(room_id, None)
            log.info("教师房间已删除，共享 TCP 已断开 room=%s", room_id)
            return
        if msg_type == messages.WELCOME:
            self._teacher_broadcast(room_id, self._teacher_session_payload(room_id))
        self._teacher_broadcast(room_id, msg)

    def _handle_upstream(self, conn: BrowserConn, session: WebSession, msg: dict) -> None:
        if session.role == messages.ROLE_TEACHER:
            self._handle_teacher_upstream(conn, session, msg)
            return
        msg_type = msg.get("type")
        room_id = session.room_id
        # 先限流再判白名单：非法类型同样消耗令牌，避免用错误帧绕过令牌桶刷屏
        if not session.allow(str(msg_type or "")):
            conn.put(
                messages.make_error(
                    E_RATE_LIMITED,
                    "请求过于频繁（普通消息 5 条/秒，一次最多提交 20 题），请稍后重试",
                    room_id,
                )
            )
            return
        if msg_type == LOCAL_LEAVE:
            self._leave_conn(conn, session)
            return
        if msg_type == LOCAL_LOBBY:
            # 大厅刷新：把桥缓存的最新房间列表回给这个页面（未加入课堂时使用）
            conn.put(self._rooms_payload())
            return
        if msg_type not in UPSTREAM_ALLOWED:
            conn.put(messages.make_error(E_ROLE_FORBIDDEN, f"浏览器桥不允许上行 {msg_type}", room_id))
            return

        if msg_type == messages.JOIN:
            nickname = str(msg.get("nickname") or session.nickname)[:24]
            session.nickname = nickname or session.nickname
            self._persist(session)
            if not session.join_sent:
                client = self._ensure_client(session)
                if client is not None:
                    # 主动退出后重新加入：恢复自动重连，之后的网络闪断仍可自愈
                    client.auto_reconnect = True
                    client.join(
                        session.student_id,
                        session.nickname,
                        messages.ROLE_STUDENT,
                        token=session.token,
                        code=self.student_code,
                    )
            else:
                self._send_snapshot(conn, session)
            return

        if session.client is None or not session.client.is_connected:
            conn.put(messages.make_error(E_AUTH_FAILED, "桥未连接服务端", room_id))
            return
        if not session.join_sent:
            conn.put(messages.make_error(E_AUTH_FAILED, "发送业务消息前必须先 JOIN", room_id))
            return

        # v1.23 聊天：桥只做形状校验，禁言/私聊可见性交给服务端
        if msg_type == messages.CHAT_SEND:
            fields = self._chat_send_fields(msg, student=True)
            if fields is None:
                conn.put(
                    messages.make_error(
                        E_BAD_REQUEST, "CHAT_SEND 字段不合法（scope/text/mentions）", room_id
                    )
                )
                return
            session.client.send(messages.make(messages.CHAT_SEND, room_id, **fields))
            return
        if msg_type == messages.CHAT_HISTORY:
            scope = msg.get("scope")
            if scope not in messages.VALID_CHAT_SCOPES:
                scope = messages.CHAT_SCOPE_ROOM
            limit = msg.get("limit")
            if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 200:
                limit = 50
            # 学生只能拉自己的私聊线程：peer_id 由服务端按会话补齐
            session.client.send(
                messages.make(
                    messages.CHAT_HISTORY, room_id, scope=scope, peer_id="", limit=limit
                )
            )
            return

        if msg_type == messages.SUBMIT:
            if not self._valid_submit(session, msg):
                conn.put(messages.make_error(E_BAD_REQUEST, "SUBMIT 字段不合法（qid/answer）", room_id))
                return
            local_ts = msg.get("local_ts")
            if not isinstance(local_ts, int):
                local_ts = messages.now_ts()
            submit_qid = str(msg.get("qid", ""))
            # B10：记录本次提交所属批次代次，供 ACK 到达时判断是否已跨轮
            session.submit_gen[submit_qid] = session.batch_gen
            session.client.send(
                messages.make(
                    messages.SUBMIT,
                    room_id,
                    qid=submit_qid,
                    answer=msg.get("answer"),
                    nonce=str(msg.get("nonce") or secrets.token_hex(16)),
                    local_ts=local_ts,
                )
            )
            return
        if msg_type == messages.RESYNC:
            session.client.send(
                messages.make(messages.RESYNC, room_id, qid=str(msg.get("qid") or ""))
            )
            return
        session.client.send(messages.make(messages.PING, room_id))

    @staticmethod
    def _chat_send_fields(msg: dict, *, student: bool) -> dict | None:
        """重建 `CHAT_SEND` 字段：只判形状，不判权限（权限在服务端 ChatManager）。

        `student=True` 时强制 `to=""`：浏览器学生端不能指定同学为私聊对象，
        即便前端被篡改，服务端也会按「学生只能发给老师」再拦一次。
        """
        scope = msg.get("scope")
        if scope not in messages.VALID_CHAT_SCOPES:
            return None
        to = msg.get("to")
        if to is None:
            to = ""
        if not isinstance(to, str) or len(to) > 64:
            return None
        text = msg.get("text")
        if not isinstance(text, str) or not text.strip():
            return None
        if len(text) > messages.CHAT_MAX_CHARS:
            return None
        client_msg_id = msg.get("client_msg_id")
        if not isinstance(client_msg_id, str) or not client_msg_id:
            client_msg_id = secrets.token_hex(16)
        if len(client_msg_id) > 64:
            return None
        mentions = msg.get("mentions")
        if mentions is None:
            mentions = []
        if (
            not isinstance(mentions, list)
            or len(mentions) > messages.CHAT_MAX_MENTIONS
            or not all(isinstance(item, str) for item in mentions)
        ):
            return None
        return {
            "scope": scope,
            "to": "" if student else to,
            "text": text,
            "client_msg_id": client_msg_id,
            "mentions": mentions,
        }

    @staticmethod
    def _valid_submit(session: WebSession, msg: dict) -> bool:
        """只判**形状**（与 `messages.py` 同口径）：内容合法性交给服务端 room（1007）。

        填空题的空串/41 字若在这里拦，浏览器会拿到本地 1009，而验收要求 1007。
        桥重启/会话重建后 `last_q is None`（桥不知道该题），此时只判「可序列化形状」，
        语义一律交给服务端裁决——否则合法提交会被本地误判 1009（W5 §2.1.6 缺口 A）。
        """
        answer = msg.get("answer")
        qid = msg.get("qid")
        if not isinstance(qid, str) or not qid:
            return False
        batch = getattr(session, "last_batch", None)
        if batch is not None:
            known = next(
                (item for item in batch.get("questions") or [] if str(item.get("qid")) == qid),
                None,
            )
            if known is None:
                return False  # 批内不存在该 qid，防串题
        else:
            known = session.last_q
            if known is None:
                return isinstance(answer, (str, list))
            if known.get("qid") != qid:
                return False  # 陈旧标签页，防串题
        qtype = str(known.get("qtype") or messages.Q_SINGLE)
        if qtype == messages.Q_MULTI:
            # 数组长度（1~4 项）属语义层：交给服务端 room 判 1007，
            # 桥若在此拦会返回本地 1009，与填空题超长（1007）口径不一致。
            return isinstance(answer, list) and all(isinstance(item, str) for item in answer)
        return isinstance(answer, str)

    def _handle_teacher_upstream(self, conn: BrowserConn, session: WebSession, msg: dict) -> None:
        """教师端上行：本地只校验字段形状，业务裁决（1004/1006 等）交给服务端。"""
        msg_type = msg.get("type")
        if not session.allow(str(msg_type or "")):
            conn.put(
                messages.make_error(
                    E_RATE_LIMITED,
                    "请求过于频繁（普通消息 5 条/秒，一次最多提交 20 题），请稍后重试",
                    session.room_id,
                )
            )
            return
        if msg_type not in TEACHER_UPSTREAM_ALLOWED:
            conn.put(
                messages.make_error(E_ROLE_FORBIDDEN, f"教师端不允许上行 {msg_type}", session.room_id)
            )
            return
        room_id = session.room_id
        if msg_type == messages.JOIN:
            if not session.authorized:
                conn.put(messages.make_error(E_AUTH_FAILED, "教师口令未通过校验", room_id))
                return
            client = self._ensure_teacher_client(room_id)
            if client is None:
                conn.put(messages.make_error(E_AUTH_FAILED, "桥未连接服务端", room_id))
                return
            self._send_teacher_snapshot(conn, session)
            return

        hub = self._hub(room_id)
        if (
            hub.client is None or not hub.client.is_connected
        ) and msg_type in (messages.ROOM_LIST, messages.ROOM_CREATE):
            # v1.19：零房间/房间刚被删时共享 TCP 可能已被回收，列表与建房要先自己建连
            self._ensure_teacher_client(room_id)
        if hub.client is None or not hub.client.is_connected:
            conn.put(messages.make_error(E_AUTH_FAILED, "桥未连接服务端", room_id))
            return
        if not hub.joined and msg_type not in (messages.ROOM_LIST, messages.ROOM_CREATE):
            # v1.19：服务端一间房都没有时，教师页还 JOIN 不进去；
            # 此时仍要允许「拉列表 / 新建房间」，否则永远建不出第一间房。
            conn.put(messages.make_error(E_AUTH_FAILED, "桥尚未加入房间，请稍候", room_id))
            return

        # v1.23 聊天：教师可发频道/私聊、切换禁言、拉任意会话历史
        if msg_type == messages.CHAT_SEND:
            fields = self._chat_send_fields(msg, student=False)
            if fields is None:
                conn.put(
                    messages.make_error(
                        E_BAD_REQUEST, "CHAT_SEND 字段不合法（scope/text/mentions）", room_id
                    )
                )
                return
            hub.client.send(messages.make(messages.CHAT_SEND, room_id, **fields))
            return

        if msg_type == messages.CHAT_MUTE:
            scope = msg.get("scope")
            muted = msg.get("muted")
            student_id = msg.get("student_id") or ""
            if (
                scope not in messages.VALID_CHAT_MUTE_SCOPES
                or not isinstance(muted, bool)
                or not isinstance(student_id, str)
                or len(student_id) > 64
                or (scope == "student" and not student_id)
            ):
                conn.put(messages.make_error(E_BAD_REQUEST, "CHAT_MUTE 字段不合法", room_id))
                return
            hub.client.send(
                messages.make(
                    messages.CHAT_MUTE,
                    room_id,
                    scope=scope,
                    student_id=student_id,
                    muted=muted,
                )
            )
            return

        if msg_type == messages.CHAT_HISTORY:
            scope = msg.get("scope")
            peer = msg.get("peer_id") or ""
            if scope not in messages.VALID_CHAT_SCOPES or not isinstance(peer, str) or len(peer) > 64:
                conn.put(messages.make_error(E_BAD_REQUEST, "CHAT_HISTORY 字段不合法", room_id))
                return
            limit = msg.get("limit")
            if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 200:
                limit = 50
            hub.client.send(
                messages.make(
                    messages.CHAT_HISTORY, room_id, scope=scope, peer_id=peer, limit=limit
                )
            )
            return

        if msg_type == messages.Q_START:
            qid = msg.get("qid")
            if not isinstance(qid, str) or not qid:
                conn.put(messages.make_error(E_BAD_REQUEST, "Q_START 缺少 qid", room_id))
                return
            fields: dict = {"qid": qid}
            if msg.get("duration_s") is not None:
                if not self._valid_duration(msg.get("duration_s")):
                    conn.put(messages.make_error(E_BAD_REQUEST, "duration_s 必须是 1~3600 的整数", room_id))
                    return
                fields["duration_s"] = msg["duration_s"]
            hub.client.send(messages.make(messages.Q_START, room_id, **fields))
            return

        if msg_type == messages.Q_BATCH:
            qids = msg.get("qids")
            if (
                not isinstance(qids, list)
                or not 1 <= len(qids) <= 20
                or not all(isinstance(item, str) and item for item in qids)
                or len(set(qids)) != len(qids)
            ):
                conn.put(messages.make_error(E_BAD_REQUEST, "qids 必须是 1~20 个不重复题号", room_id))
                return
            if not self._valid_duration(msg.get("duration_s")):
                conn.put(messages.make_error(E_BAD_REQUEST, "duration_s 必须是 1~3600 的整数", room_id))
                return
            hub.client.send(
                messages.make(
                    messages.Q_BATCH, room_id, qids=list(qids), duration_s=msg["duration_s"]
                )
            )
            return

        if msg_type == messages.Q_CLOSE:
            qid = msg.get("qid")
            if not isinstance(qid, str) or not qid:
                conn.put(messages.make_error(E_BAD_REQUEST, "Q_CLOSE 缺少 qid", room_id))
                return
            hub.client.send(messages.make(messages.Q_CLOSE, room_id, qid=qid))
            return

        if msg_type == messages.Q_DEFINE:
            fields = self._teacher_define_fields(msg)
            if fields is None:
                conn.put(messages.make_error(E_BAD_REQUEST, "Q_DEFINE 字段不合法（题型/题干/选项/答案/时长）", room_id))
                return
            hub.client.send(messages.make(messages.Q_DEFINE, room_id, **fields))
            return

        if msg_type == messages.Q_DELETE:
            qid = msg.get("qid")
            if not isinstance(qid, str) or not qid:
                conn.put(messages.make_error(E_BAD_REQUEST, "Q_DELETE 缺少 qid", room_id))
                return
            hub.client.send(messages.make(messages.Q_DELETE, room_id, qid=qid))
            return

        if msg_type == messages.ROOM_NEW:
            hub.client.send(messages.make(messages.ROOM_NEW, room_id))
            return

        if msg_type == messages.ROOM_LIST:
            hub.client.send(messages.make(messages.ROOM_LIST, room_id))
            return

        if msg_type == messages.ROOM_CREATE:
            target = msg.get("room_id")
            if not isinstance(target, str) or not messages.valid_room_id(target):
                conn.put(messages.make_error(E_BAD_REQUEST, "ROOM_CREATE 的 room_id 不合法", room_id))
                return
            fields = {"title": str(msg.get("title") or "")[:64]}
            if not hub.joined:
                # v1.19 零房间引导：未 JOIN 时由桥补上教师身份（服务端只在这种状态下采用）
                fields.update(owner_id=self.teacher_id, owner_name="老师")
                if self.teacher_token:
                    fields["token"] = self.teacher_token
            hub.client.send(messages.make(messages.ROOM_CREATE, target, **fields))
            return

        if msg_type == messages.ROOM_CLOSE:
            target = msg.get("room_id")
            if not isinstance(target, str) or not messages.valid_room_id(target):
                conn.put(messages.make_error(E_BAD_REQUEST, "ROOM_CLOSE 的 room_id 不合法", room_id))
                return
            hub.client.send(messages.make(messages.ROOM_CLOSE, target))
            return

        hub.client.send(messages.make(messages.PING, room_id))

    @staticmethod
    def _teacher_define_fields(msg: dict) -> dict | None:
        """只校验 Q_DEFINE 的**形状**；题型语义（选项 2~4、accept 1~8 等）交给 room。"""
        qtype = msg.get("qtype")
        if qtype not in messages.VALID_QTYPES:
            return None
        stem = msg.get("stem")
        if not isinstance(stem, str) or not stem.strip() or len(stem) > 300:
            return None
        options = msg.get("options")
        if not isinstance(options, list) or not all(isinstance(item, str) for item in options):
            return None
        correct = msg.get("correct")
        if not isinstance(correct, str) or not correct:
            return None
        accept = msg.get("accept")
        if accept is not None and (
            not isinstance(accept, list) or not all(isinstance(item, str) for item in accept)
        ):
            return None
        duration_s = msg.get("duration_s")
        if not Bridge._valid_duration(duration_s):
            return None
        fields = {
            "qtype": qtype,
            "stem": stem,
            "options": list(options),
            "correct": correct,
            "accept": list(accept or []),
            "duration_s": duration_s,
        }
        qid = msg.get("qid")
        if qid is not None:
            if not isinstance(qid, str) or not qid:
                return None
            fields["qid"] = qid
        return fields

    @staticmethod
    def _valid_duration(value) -> bool:
        return isinstance(value, int) and not isinstance(value, bool) and 1 <= value <= 3600

    # ------------------------------------------------------------------ session
    def _get_session(
        self,
        sid: str,
        role: str = messages.ROLE_STUDENT,
        nickname: str | None = None,
        room_id: str | None = None,
    ) -> WebSession | None:
        """按 sid 取会话；sid 已存在但角色与端点不符时返回 None（G7，由调用方回 403）。

        `?room=` 选教室：教师会话可随时切换；学生会话仅在未 JOIN / 已断开 TCP 时切换，
        避免答题中途页面被静默换房。新建学生会话会从本地会话文件恢复上次房间。
        """
        with self._lock:
            session = self.sessions.get(sid)
            if session is not None:
                if session.role != role:
                    return None
                if room_id and room_id != session.room_id:
                    # 教师可在任意时刻切换教室（页面 /teacher?room=B）；
                    # 学生仅能在尚未 JOIN（或已断开 TCP）时换房，避免答题中途被静默换房。
                    if role == messages.ROLE_TEACHER:
                        session.room_id = room_id
                        session.join_sent = False
                        session.last_q = None
                        session.last_batch = None
                    elif not session.join_sent:
                        # v1.23：只要还没加入（含 JOIN 失败后残留的僵尸 TCP），就允许换房，
                        # 否则页面带着 `?room=B` 过来也只会对着已删除的旧房间 JOIN → 1001 死循环
                        session.room_id = room_id
                return session
            room = room_id or self.room_id
            if role == messages.ROLE_TEACHER:
                session = WebSession(
                    sid=sid,
                    room_id=room,
                    student_id=self.teacher_id,
                    nickname="老师",
                    token=self.teacher_token or secrets.token_hex(16),
                    role=messages.ROLE_TEACHER,
                    authorized=not bool(self.teacher_token),
                    last_active=time.monotonic(),
                )
            else:
                saved = self._read_session_file(sid)
                saved_room = str(saved.get("room_id") or "")
                if not room_id and messages.valid_room_id(saved_room):
                    # 刷新页面未带 ?room= 时沿用上次加入的教室
                    room = saved_room
                session = WebSession(
                    sid=sid,
                    room_id=room,
                    student_id=str(saved.get("student_id") or f"web-{sid[:12]}"),
                    nickname=str(saved.get("nickname") or nickname or f"网页学生{sid[:6]}"),
                    token=str(saved.get("token") or secrets.token_hex(16)),
                    last_active=time.monotonic(),
                )
                self._persist(session)
            self.sessions[sid] = session
            return session

    def _ensure_client(self, session: WebSession) -> NetClient | None:
        stale: NetClient | None = None
        with session.lock:
            client = session.client
            if client is not None and client.is_connected and client.room_id == session.room_id:
                return client
            if client is not None:
                # 僵尸连接：会话已换到别的房间，但这条 TCP 还绑在旧房间上。
                # 复用它会一直对着已删除的房间 JOIN → 1001，页面表现为「加入失败」。
                stale, session.client = client, None
        if stale is not None:
            stale.auto_reconnect = False
            try:
                stale.close()
            except Exception:  # noqa: BLE001 - 关闭旧连接失败不影响换房
                log.debug("关闭学生旧连接失败", exc_info=True)
        client = NetClient(
            self.server_host,
            self.server_port,
            session.room_id,
            heartbeat_s=self.heartbeat_s,
            on_message=lambda msg, s=session: self._on_server_message(s, msg),
            on_state=lambda event, detail, s=session: self._on_tcp_state(s, event, detail),
        )
        if not client.connect():
            session.client = None
            return None
        session.client = client
        return client

    def _on_tcp_state(self, session: WebSession, event: str, detail: str) -> None:
        # 学生主动 LEAVE 时桥已先把 client 置空再 close：不要把它广播成「服务端中断」，
        # 否则页面会把刚退出的状态又显示为断线重连中。
        if event == "closed" and session.client is None:
            return
        self._broadcast(
            session,
            {
                "type": "BRIDGE_STATE",
                "event": event,
                "detail": detail,
                "room_id": session.room_id,
                "tcp_connected": bool(session.client and session.client.is_connected),
            },
        )

    def _on_server_message(self, session: WebSession, msg: dict) -> None:
        msg_type = msg.get("type")
        session.last_active = time.monotonic()
        if msg_type == messages.WELCOME:
            session.join_sent = True
            session.session_id = str(msg.get("session_id", ""))
            session.teacher_online = bool(msg.get("teacher_online", True))
            self._broadcast(session, self._session_payload(session))
            cached = self._replay_payload(session)
            if cached is not None:
                self._broadcast(session, cached)
            # v1.23：把 WELCOME 直达页面，供聊天面板读取首屏禁言/锁定状态。
            # 页面没有 WELCOME 的旧逻辑，只新增 chat_* 字段的消费者。
            self._broadcast(session, msg)
            return
        if msg_type == messages.Q_STARTED:
            session.last_q = msg
            session.last_batch = None
            session.submitted_qid = ""
        elif msg_type == messages.BATCH_STARTED:
            # 批量题：缓存整批题面与共享截止时间，刷新后仍能继续逐题作答
            # 不清 submit_gen：其中的旧代次正是用来识别「上一轮迟到 ACK」的依据
            session.batch_gen += 1
            msg = dict(msg, _batch_gen=session.batch_gen)
            session.last_batch = msg
            session.last_q = None
            session.submitted_qid = ""
        elif msg_type == messages.Q_CLOSED:
            # 批内任意题收卷即整批结束，单题/批量缓存一并丢弃
            session.last_q = None
            session.last_batch = None
        elif msg_type == messages.ROOM_CLOSED:
            # 老师删除了本学生所在的房间：立刻退出并回到「未加入课堂」，
            # 同时关掉自动重连（否则 NetClient 会反复 JOIN 一个已经不存在的房间）。
            client = session.client
            session.client = None
            session.join_sent = False
            session.session_id = ""
            session.last_q = None
            session.last_batch = None
            session.submitted_qid = ""
            if client is not None:
                client.auto_reconnect = False
                client.close()
            payload = self._session_payload(session)
            payload.update({"left": True, "reason": "room_closed"})
            self._broadcast(session, payload)
            self._broadcast(session, self._rooms_payload())
            log.info(
                "ROOM_CLOSED 房间被删除，学生已退出 sid=%s room=%s",
                session.sid[:8],
                msg.get("room_id"),
            )
            return
        elif msg_type == messages.ROOM_RESET:
            # 老师新建课堂：桥内缓存的上一题必须丢弃，否则刷新页面会重放旧题
            session.last_q = None
            session.last_batch = None
            session.submitted_qid = ""
            # 代次继续自增；submit_gen 保留，用于识别新建课堂前发出的迟到 ACK
            session.batch_gen += 1
            # v1.16：服务端不再把学生标 DEAD，桥也不退出房间——保留 join_sent/session_id/
            # 自动重连，学生仍算在线，只是页面顶部弹出「老师已开启新一轮课堂」的提醒。
            # 这条 ROOM_RESET 在下文按协议原样直传给页面。
        elif msg_type in (messages.SUBMIT_ACK, messages.SUBMIT_DUP):
            qid = str(msg.get("qid") or "")
            gen = session.submit_gen.get(qid)
            if session.last_batch is not None and gen is not None and gen != session.batch_gen:
                # B10：上一轮（已收卷/已新建课堂）的迟到确认，只丢 pending，不推进新一轮
                log.info("丢弃跨轮迟到确认 %s qid=%s gen=%s/%s", msg_type, qid, gen, session.batch_gen)
                return
            session.submitted_qid = qid or session.submitted_qid
            if gen is not None:
                msg = dict(msg, _batch_gen=gen)
            if qid and session.last_batch is not None:
                submitted = {str(item) for item in session.last_batch.get("submitted_qids") or []}
                submitted.add(qid)
                session.last_batch = dict(session.last_batch, submitted_qids=sorted(submitted))
        elif msg_type == messages.RESYNC_STATE:
            # 服务端权威：有 my_submission 记为已交，没有则清掉桥内缓存
            qid = str(msg.get("qid") or "")
            if msg.get("my_submission"):
                session.submitted_qid = qid
            elif session.submitted_qid == qid:
                session.submitted_qid = ""
        elif msg_type == messages.ERROR:
            session.last_error = int(msg.get("code", 0))
            if session.last_error == E_ROOM_NOT_FOUND and not session.join_sent:
                # 房间不存在（常见于老师刚删掉这间房）：关掉 NetClient 的自动重连，
                # 否则它会对着一间不存在的房间反复 PING/重连，页面就一直卡在
                # 「服务器中断，恢复中…」，换房也会被这条僵尸 TCP 挡住。
                client = session.client
                session.client = None
                session.session_id = ""
                if client is not None:
                    client.auto_reconnect = False
                    client.close()
        # 服务端下行消息子集直传，字段名与协议完全一致
        self._broadcast(session, msg)

    def _session_payload(self, session: WebSession) -> dict:
        return {
            "type": "SESSION",
            "ok": True,
            "room_id": session.room_id,
            "room_title": self._room_title(session.room_id),
            "student_id": session.student_id,
            "nickname": session.nickname,
            "joined": session.join_sent,
            "session_id": session.session_id,
            # v1.19：学生页据此提示「当前老师不在线」
            "teacher_online": session.teacher_online,
        }

    def _leave_conn(self, conn: BrowserConn, session: WebSession) -> None:
        """退出房间：多标签页时只退出发起 LEAVE 的那个标签。

        以前无论几个标签都按 session 退出（断开共享 TCP + 广播 left），一个标签点
        「退出房间」会把同一浏览器的其它标签一起静默踢出，其它标签直到下一次心跳
        失败才发现，期间还在显示「已加入」。
        """
        with session.lock:
            multi = len(session.conns) > 1
            if multi:
                if conn in session.conns:
                    session.conns.remove(conn)
                session.refs = max(0, session.refs - 1)
                session.last_active = time.monotonic()
        if not multi:
            self._leave_session(session)
            return
        log.info("学生多标签退出（仅本标签） sid=%s", session.sid[:8])
        conn.put(
            {
                "type": "SESSION",
                "role": messages.ROLE_STUDENT,
                "room_id": session.room_id,
                "nickname": session.nickname,
                "student_id": session.student_id,
                "left": True,
                "reason": "leave",
                "joined": False,
            }
        )

    def _leave_session(self, session: WebSession) -> None:
        """学生主动退出：断开服务端 TCP（服务端按 LEAVE 立即广播在线人数），
        但保留桥会话与身份，便于同一标签页点「加入课堂」后快速重连认领。"""
        with session.lock:
            client, session.client = session.client, None
            session.join_sent = False
            session.session_id = ""
            session.last_q = None
            session.last_batch = None
            session.submitted_qid = ""
            session.last_error = 0
            session.leave_at = None
            session.last_active = time.monotonic()
        if client is not None:
            client.close()
        payload = self._session_payload(session)
        payload["left"] = True
        self._broadcast(session, payload)
        # 回到未加入状态：立即给一份房间列表，页面不用等下一次推送
        self._broadcast(session, self._rooms_payload())

    def _broadcast(self, session: WebSession, msg: dict) -> None:
        with session.lock:
            conns = list(session.conns)
        for conn in conns:
            conn.put(msg)

    # ------------------------------------------------------------------ 持久化
    def _session_file(self, sid: str) -> Path:
        return self.session_dir / f"{sid}.json"

    def _read_session_file(self, sid: str) -> dict:
        try:
            data = json.loads(self._session_file(sid).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return {}
        return data if isinstance(data, dict) else {}

    def _persist(self, session: WebSession) -> None:
        try:
            self.session_dir.mkdir(parents=True, exist_ok=True)
            self._session_file(session.sid).write_text(
                json.dumps(
                    {
                        "sid": session.sid,
                        "room_id": session.room_id,
                        "student_id": session.student_id,
                        "nickname": session.nickname,
                        "token": session.token,
                        "updated_ts": messages.now_ts(),
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
        except OSError as exc:
            log.warning("会话文件写入失败 sid=%s: %s", session.sid[:8], exc)

    def _drop_session_file(self, sid: str) -> None:
        """会话被回收时一并删除持久化文件，避免 `data/web/` 无限累积孤儿 .json。"""
        try:
            self._session_file(sid).unlink()
        except FileNotFoundError:
            pass
        except OSError as exc:
            log.warning("会话文件删除失败 sid=%s: %s", sid[:8], exc)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ClassLive 浏览器桥（W4 骨架）")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--server-host", default="127.0.0.1")
    parser.add_argument("--server-port", type=int, default=9000)
    parser.add_argument("--room", default="demo-room")
    parser.add_argument("--room-title", default=DEFAULT_ROOM_TITLE)
    parser.add_argument("--config", default=str(PROJECT_ROOT / "config.json"))
    parser.add_argument(
        "--insecure",
        action="store_true",
        help="允许在非本机绑定时不设教师口令（仅内网演示，切勿用于正式课堂）",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    room_id = args.room
    room_title = args.room_title
    teacher_id = "T01-web"
    teacher_token = ""
    student_code = ""
    try:
        config = json.loads(Path(args.config).read_text(encoding="utf-8"))
        room_id = config["room"]["room_id"]
        room_title = config["room"].get("title", room_title)
        teacher_cfg = config.get("teacher") or {}
        # 浏览器教师使用独立身份（`T01-web`），避免与桌面老师端互踢；
        # 凭证沿用 config.teacher.token（服务端 R13 校验）。
        teacher_id = f"{teacher_cfg.get('id') or 'T01'}-web"
        teacher_token = str(teacher_cfg.get("token") or "").strip()
        student_code = str((config.get("student") or {}).get("code") or "").strip()
    except (OSError, KeyError, json.JSONDecodeError):
        pass

    bridge = Bridge(
        host=args.host,
        port=args.port,
        server_host=args.server_host,
        server_port=args.server_port,
        room_id=room_id,
        room_title=room_title,
        teacher_id=teacher_id,
        teacher_token=teacher_token,
        student_code=student_code,
    )
    if teacher_token:
        log.info("教师端已启用口令校验：打开 /teacher 后需输入 config.teacher.token")
    elif args.host not in ("127.0.0.1", "localhost", "::1"):
        # v1.23：绑到 0.0.0.0 / 内网卡却没有口令 = 任何人打开 /teacher 都能删房间、
        # 收卷、看全班答案。这种组合直接拒绝启动，要演示请显式加 --insecure。
        if not args.insecure:
            log.error(
                "拒绝启动：--host=%s 对外开放，但 config.teacher.token 为空。"
                "请在 config.json 的 teacher.token 里设置口令（如 6 位数字），"
                "或本机演示时用 --host 127.0.0.1；确实要在内网无口令演示，加 --insecure。",
                args.host,
            )
            return 2
        log.warning("teacher.token 为空且已 --insecure：教师端无需口令，切勿用于正式课堂")
    else:
        log.info("teacher.token 为空：教师端无需口令（仅限本机）")
    log.info("Bridge listening on http://%s:%s → server %s:%s", args.host, args.port, args.server_host, args.server_port)
    try:
        bridge.serve_forever()
    except KeyboardInterrupt:
        bridge.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
