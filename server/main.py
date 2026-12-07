"""ClassLive 服务端入口：accept 循环、每连接一线程、消息路由、心跳回收。

启动：
    python -m server.main
    python -m server.main --config config.json
"""

from __future__ import annotations

import argparse
import ctypes
import ipaddress
import itertools
import json
import logging
import os
import random
import re
import socket
import sys
import threading
import time
import uuid
from pathlib import Path

from protocol import messages
from protocol.errors import (
    E_AUTH_FAILED,
    E_BAD_REQUEST,
    E_CHAT_TARGET_OFFLINE,
    E_PERSIST_FAILED,
    E_Q_NOT_LIVE,
    E_RATE_LIMITED,
    E_ROLE_FORBIDDEN,
    E_ROOM_FULL,
    E_ROOM_LOCKED,
    E_ROOM_NOT_FOUND,
    ProtocolError,
)

from .chat import MAX_HISTORY_LIMIT, ChatManager
from .connection import Connection
from .registry import CONN_DEAD, CONN_OPEN, STATE_ANSWERED, STATE_ANSWERING, SessionRegistry
from .room import Q_DRAFT, RoomManager, normalize_text
from .rooms import RoomContext
from .stats import StatsAggregator
from .store import Store
from .timer import TimerScheduler

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = PROJECT_ROOT / "config.json"

log = logging.getLogger("classlive.server")


def load_config(path: str | Path) -> dict:
    """读配置；任何文件/JSON 问题都转成「带文件名」的 ValueError，方便入口友好报错。"""
    try:
        with open(path, encoding="utf-8") as fp:
            data = json.load(fp)
    except OSError as exc:
        raise ValueError(f"无法读取配置文件 {path}：{exc.strerror or exc}") from exc
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"配置文件 {path} 不是合法 JSON（第 {exc.lineno} 行第 {exc.colno} 列：{exc.msg}）"
        ) from exc
    if not isinstance(data, dict):
        raise ValueError(f"配置文件 {path} 顶层必须是 JSON 对象")
    return data


def _set_console_title(title: str) -> None:
    if os.name != "nt":
        return
    try:
        ctypes.windll.kernel32.SetConsoleTitleW(title)
    except Exception:
        pass


def _is_loopback_host(host: str) -> bool:
    """判断监听地址是否仅限本机；主机名仅接受 localhost，其余一律视为对外暴露。"""
    host = (host or "").strip().lower()
    if not host:
        return False
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _int_in_range(name: str, value, *, default: int, low: int, high: int) -> int:
    """把配置里的整数收进 [low, high]：类型不对回退默认值，越界记 WARNING 后夹紧。

    配置写错不该让服务端起不来（端口这类必须精确的字段另行硬校验），但也不能像旧版
    那样静默生效：`chat.max_chars=-1` 会让所有聊天被拒，`timing.heartbeat_interval_s=0`
    会让客户端高频 PING，都只是"看起来启动了"。
    """
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        log.warning("配置 %s=%r 不是整数，回退默认值 %s", name, value, default)
        return default
    if parsed < low or parsed > high:
        clamped = min(max(parsed, low), high)
        log.warning(
            "配置 %s=%s 超出允许范围 %s~%s，已按 %s 生效", name, parsed, low, high, clamped
        )
        return clamped
    return parsed


def _float_in_range(name: str, value, *, default: float, low: float, high: float) -> float:
    """浮点版 `_int_in_range`，语义相同。"""
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        log.warning("配置 %s=%r 不是数字，回退默认值 %s", name, value, default)
        return default
    if parsed < low or parsed > high:
        clamped = min(max(parsed, low), high)
        log.warning(
            "配置 %s=%s 超出允许范围 %s~%s，已按 %s 生效", name, parsed, low, high, clamped
        )
        return clamped
    return parsed


class ClassLiveServer:
    def __init__(self, config: dict, *, allow_insecure_teacher: bool = False):
        if not isinstance(config, dict):
            raise ValueError("配置内容必须是 JSON 对象")
        server_cfg = config.get("server")
        timing = config.get("timing", {})
        room_cfg = config.get("room")
        if not isinstance(server_cfg, dict):
            raise ValueError("配置缺少 server 段（需要 server.host / server.port）")
        if not isinstance(room_cfg, dict) or not room_cfg.get("room_id"):
            raise ValueError("配置缺少 room 段或 room.room_id")
        if not isinstance(config.get("questions"), list):
            raise ValueError("配置缺少 questions 数组")

        self.host = server_cfg.get("host", "127.0.0.1")
        # 端口必须精确，不能夹紧：越界会在 bind() 抛 OverflowError（它不是 OSError），
        # 旧版对端口不做校验，直接漏出 Python traceback；这里在启动前拦成中文报错。
        try:
            self.port = int(server_cfg.get("port", 9000))
        except (TypeError, ValueError):
            raise ValueError(
                f"server.port 必须是整数，当前为 {server_cfg.get('port')!r}"
            ) from None
        if not 0 <= self.port <= 65535:
            raise ValueError(
                f"server.port 必须在 0~65535（0 表示由系统分配），当前为 {self.port}"
            )
        self.backlog = _int_in_range(
            "server.backlog", server_cfg.get("backlog", 64), default=64, low=1, high=4096
        )
        self.max_pending_auth = _int_in_range(
            "server.max_pending_auth",
            server_cfg.get("max_pending_auth", 64),
            default=64,
            low=1,
            high=65536,
        )
        # P0-4：认证后的总连接上限，防止连接数无限增长拖垮「每连接一线程」模型。
        self.max_connections = _int_in_range(
            "server.max_connections",
            server_cfg.get("max_connections", 512),
            default=512,
            low=1,
            high=65536,
        )
        self.room_id = room_cfg["room_id"]
        self.default_room_id = self.room_id
        # v1.14：批量发题默认是否按学生随机题序（Q_BATCH 的 shuffle 字段可单次覆盖）。
        self.shuffle_questions = bool(room_cfg.get("shuffle_questions", False))
        # 每房间在线学生配额（0 = 不限制）；全局限流（连接数 / 令牌桶）仍由 server.* 负责。
        self.max_room_students = _int_in_range(
            "server.max_room_students",
            server_cfg.get("max_room_students", 200),
            default=200,
            low=0,
            high=65536,
        )
        # v1.24：房间总数上限（0 = 不限制）。只约束「新建」，不阻拦重启恢复，避免旧库起不来。
        self.max_rooms = _int_in_range(
            "server.max_rooms", server_cfg.get("max_rooms", 50), default=50, low=0, high=65536
        )
        # v1.23 聊天：课堂频道是否允许学生发言、答题中是否暂停频道、单条字数上限。
        chat_cfg = config.get("chat") or {}
        self.chat_enabled = bool(chat_cfg.get("enabled", True))
        self.chat_student_can_broadcast = bool(chat_cfg.get("student_can_broadcast", True))
        self.chat_mute_during_live = bool(chat_cfg.get("mute_during_live", True))
        # `chat.max_chars` 只能调小，不能调大：协议层 `messages.validate()` 用常量
        # `CHAT_MAX_CHARS` 作硬上限，超出部分永远到不了（房间侧本就按
        # `min(..., CHAT_MAX_CHARS)` 建 ChatManager）。旧版的问题是对「配了 1000」这种
        # 写法完全沉默——管理员以为自己调大了，实际仍是 500。这里在源头夹紧并告警，
        # 让「配置值 = 实际生效值」，WELCOME/CHAT_STATE 报的数字也就不会说谎。
        self.chat_max_chars = _int_in_range(
            "chat.max_chars",
            chat_cfg.get("max_chars", messages.CHAT_MAX_CHARS),
            default=messages.CHAT_MAX_CHARS,
            low=1,
            high=messages.CHAT_MAX_CHARS,
        )
        # v1.24：历史缓冲条数（内存），大班/长课可调大；DB 仍保留全量
        self.chat_room_buffer = _int_in_range(
            "chat.room_buffer", chat_cfg.get("room_buffer", 200), default=200, low=20, high=5000
        )
        self.chat_dm_buffer = _int_in_range(
            "chat.dm_buffer", chat_cfg.get("dm_buffer", 100), default=100, low=10, high=5000
        )
        # 决策 1：一个房间同时只允许一位老师在线（同名重连/接管不受影响）。
        self.single_teacher_per_room = bool(chat_cfg.get("single_teacher_per_room", True))
        # 演示观测台豁免：control_panel 以 T02 身份加入，不占主讲名额；
        # 它保留发题/收卷能力（演示需要），但不收私聊、不能发言/禁言，见 N2。
        self.extra_teacher_ids = {
            str(item) for item in (chat_cfg.get("extra_teacher_ids") or []) if str(item)
        }
        # v1.24：可选课堂口令（`student.code`）。非空时学生 JOIN 必须带对 `code`，
        # 否则回 1002。这是**粗粒度门禁**（防无 config 的第三方客户端），不是逐人身份认证。
        student_cfg = config.get("student") or {}
        self.student_code = str(student_cfg.get("code") or "").strip()
        # 学生换 token 接管旧会话：默认禁止（否则任意 token 可冒用他人学号接管历史作答）。
        # 教室场景若需要「学生重装客户端后自动接管」，显式开 server.allow_student_takeover。
        self.allow_student_takeover = bool(server_cfg.get("allow_student_takeover", False))
        suspect_after_s = _float_in_range(
            "timing.suspect_after_s",
            timing.get("suspect_after_s", 30),
            default=30.0,
            low=1.0,
            high=86400.0,
        )
        dead_after_s = _float_in_range(
            "timing.dead_after_s",
            timing.get("dead_after_s", 60),
            default=60.0,
            low=1.0,
            high=86400.0,
        )
        if dead_after_s <= suspect_after_s:
            # 「DEAD 早于 SUSPECT」会让会话在还没被判可疑时就直接关连接，等于配置失效。
            adjusted = suspect_after_s + 1.0
            log.warning(
                "配置 timing.dead_after_s=%s 不大于 suspect_after_s=%s，已按 %s 生效",
                dead_after_s,
                suspect_after_s,
                adjusted,
            )
            dead_after_s = adjusted
        self._registry_cfg = {
            "suspect_after_s": suspect_after_s,
            "dead_after_s": dead_after_s,
        }
        # v1.13：多房间。rooms 是唯一权威容器；默认房间由 config.room 指定，
        # 额外房间来自 config.rooms[] 或教师运行时 ROOM_CREATE。
        self._rooms_lock = threading.RLock()
        self.rooms: dict[str, RoomContext] = {}
        self._question_bank = config["questions"]
        self.heartbeat_interval_s = _int_in_range(
            "timing.heartbeat_interval_s",
            timing.get("heartbeat_interval_s", 10),
            default=10,
            low=1,
            high=3600,
        )
        self.scan_interval_s = _float_in_range(
            "timing.heartbeat_scan_interval_s",
            timing.get("heartbeat_scan_interval_s", 1.0),
            default=1.0,
            low=0.05,
            high=60.0,
        )
        # P0-2：提交风暴下的 STATS 合并窗口；首帧仍立即推送，尾帧在窗口后补发。
        self.stats_min_interval_s = (
            _float_in_range(
                "timing.stats_min_interval_ms",
                timing.get("stats_min_interval_ms", 60),
                default=60.0,
                low=0.0,
                high=5000.0,
            )
            / 1000.0
        )

        # 教师凭证（R13）：`teacher.token` 为空表示不启用校验（仅允许本机部署）；
        # 配置后 teacher 角色 JOIN 必须携带该 token，否则回 1002。
        teacher_cfg = config.get("teacher") or {}
        self.teacher_token = str(teacher_cfg.get("token") or "").strip()
        if not self.teacher_token:
            allow_insecure = bool(
                server_cfg.get("allow_insecure_teacher", False) or allow_insecure_teacher
            )
            if _is_loopback_host(str(self.host)):
                log.info("teacher.token 未配置：仅建议在本机（回环地址）运行时保持此状态")
            elif not allow_insecure:
                # S1：非回环暴露 + 无凭证 = 局域网内任意客户端可冒充教师发题/收卷，必须拒绝启动。
                raise ValueError(
                    "拒绝启动：server.host={} 不是回环地址，但 teacher.token 为空，"
                    "任何能连上该端口的客户端都可冒充教师。请在 config.json 的 teacher.token "
                    "设置凭证；确需无凭证对外提供服务时，显式加 --insecure 或设置 "
                    "server.allow_insecure_teacher=true。".format(self.host)
                )
            else:
                log.warning(
                    "安全告警：已显式允许无教师凭证对外监听（host=%s）；"
                    "任何能连上本端口的客户端都可 JOIN role=teacher 发题/收卷",
                    self.host,
                )

        if self.extra_teacher_ids and not self.teacher_token:
            # N2：观测台保留发题/收卷能力，空 token 时同网段仍可冒充它，需强口令。
            log.warning(
                "OBSERVER_NO_TOKEN extra_teacher_ids=%s 但 teacher.token 为空："
                "仅应在本机/受信网段使用；对外部署请设置 teacher.token",
                sorted(self.extra_teacher_ids),
            )

        db_path = Path(config.get("storage", {}).get("path", "data/classlive.db"))
        if not db_path.is_absolute():
            db_path = PROJECT_ROOT / db_path
        self.store = Store(db_path)
        self.timer = TimerScheduler()
        self.discovery = None
        discovery_cfg = config.get("discovery") or {}
        if discovery_cfg.get("enabled"):
            from .discovery import DEFAULT_UDP_PORT, DiscoveryResponder

            self.discovery = DiscoveryResponder(
                self.room_id,
                room_cfg.get("title", self.room_id),
                self.port,
                udp_port=int(discovery_cfg.get("port", DEFAULT_UDP_PORT)),
                bind_host=str(discovery_cfg.get("bind_host", "0.0.0.0")),
            )

        self._running = False
        self._sock: socket.socket | None = None
        self._conn_threads: set[threading.Thread] = set()
        self._conns: set[Connection] = set()
        self._threads_lock = threading.Lock()
        self._shutdown_lock = threading.Lock()
        self._shutdown_done = False
        self._stats_lock = threading.Lock()
        # (room_id, qid) → 待补发 / 上次发送时间：多房间共用同一个合并线程。
        self._stats_dirty: set[tuple[str, str]] = set()
        self._stats_last_sent: dict[tuple[str, str], float] = {}
        self._stats_stop = threading.Event()
        self._stats_thread: threading.Thread | None = None
        self._seq = itertools.count(1)
        # v1.18 大厅：主动拉过房间列表、但还没 JOIN 的连接。房间创建/删除时向它们推送最新列表，
        # 让「未加入课堂」的学生端实时同步。
        self._lobby_conns: set[Connection] = set()

        for room_id, title in self._room_specs(room_cfg, config):
            self._create_context(room_id, title)
        # 运行时 ROOM_CREATE 建出来的房间只在 rooms 表里；重启时按表恢复，
        # 避免「房间消失但提交还在库中」的悬空数据。
        self._restore_persisted_rooms()
        self._load_question_customizations()
        self._recover()

    # ------------------------------------------------------------------ rooms（v1.13）
    def _deleted_rooms(self) -> set[str]:
        """v1.19：被教师删除的内置房间（墓碑）。读失败时按「未删除」处理，不影响启动。"""
        try:
            return self.store.list_deleted_rooms()
        except Exception:
            log.warning("room_tombstones 读取失败：本次按 config 重建内置房间", exc_info=True)
            return set()

    def _room_specs(self, room_cfg: dict, config: dict) -> list[tuple[str, str]]:
        """默认房间 + `config.rooms[]`（去重，默认房间永远第一个）。

        v1.19：config 里的内置房间同样允许教师在界面上删除，删除后写入墓碑，
        因此这里要过滤掉墓碑里的 room_id，否则重启会把删掉的房间又建回来。
        """
        specs: list[tuple[str, str]] = [
            (self.default_room_id, str(room_cfg.get("title") or self.default_room_id))
        ]
        seen = {self.default_room_id}
        for item in config.get("rooms") or []:
            if not isinstance(item, dict):
                raise ValueError("config.rooms 的每个元素必须是对象")
            room_id = str(item.get("room_id") or "").strip()
            if not messages.valid_room_id(room_id):
                raise ValueError(f"config.rooms 中存在非法 room_id: {room_id!r}")
            if room_id in seen:
                raise ValueError(f"config.rooms 中存在重复 room_id: {room_id}")
            seen.add(room_id)
            specs.append((room_id, str(item.get("title") or room_id)))
        deleted = self._deleted_rooms()
        if deleted:
            skipped = sorted(deleted & seen)
            specs = [(rid, title) for rid, title in specs if rid not in deleted]
            log.info("ROOM_SPECS_SKIP_DELETED ids=%s", skipped)
            if self.default_room_id in deleted:
                # v1.24：默认房间被墓碑删除后，不带 --room 的客户端会 JOIN 到不存在的房间。
                # 这里必须在启动时就喊出来，否则只有一条含糊的 default=... questions=0。
                log.error(
                    "DEFAULT_ROOM_DELETED default=%s 已被删除（room_tombstones）："
                    "不带 --room 的教师/学生会收到 1001。请用 --room 指定现存房间，"
                    "或在教师端大厅重新建房间；如需恢复默认房间，先删除 data/classlive.db "
                    "中 room_tombstones 里对应行再重启。",
                    self.default_room_id,
                )
        return specs

    def _create_context(
        self,
        room_id: str,
        title: str,
        *,
        questions: list[dict] | None = None,
        owner_id: str = "",
        owner_name: str = "",
    ) -> RoomContext:
        """构造并登记一个房间上下文；重复 room_id 直接拒绝（调用方先判存在）。"""
        ctx = RoomContext.build(
            room_id,
            title,
            questions if questions is not None else self._question_bank,
            SessionRegistry(**self._registry_cfg),
            owner_id=owner_id,
            owner_name=owner_name,
        )
        if self.chat_enabled:
            ctx.chat = ChatManager(
                room_id,
                self.store,
                # 与协议校验器同口径：config 配大了也不能超过 CHAT_MAX_CHARS，
                # 否则客户端按 WELCOME 里的上限输入、却在校验层被 1009 拒绝。
                max_chars=min(self.chat_max_chars, messages.CHAT_MAX_CHARS),
                student_can_broadcast=self.chat_student_can_broadcast,
                mute_during_live=self.chat_mute_during_live,
                room_buffer=self.chat_room_buffer,
                dm_buffer=self.chat_dm_buffer,
            )
        with self._rooms_lock:
            if room_id in self.rooms:
                raise ValueError(f"room_id 已存在: {room_id}")
            self.rooms[room_id] = ctx
        return ctx

    def _default_ctx(self) -> RoomContext:
        ctx = self.rooms.get(self.default_room_id)
        if ctx is None:  # 启动期/关闭后访问，明确报错而不是静默指向别的房间
            raise KeyError(f"默认房间不存在: {self.default_room_id}")
        return ctx

    def _restore_persisted_rooms(self) -> None:
        """恢复运行时创建的房间（`rooms` 表里有、config 里没有）。"""
        try:
            rows = self.store.list_rooms()
        except Exception:
            log.warning("rooms 表读取失败：本次只恢复 config 中的房间", exc_info=True)
            return
        restored = 0
        for row in rows:
            room_id = str(row.get("room_id") or "")
            # 归档房间（`<room_id>@archive-...`）不再参与在线恢复，只供导出复盘。
            if not room_id or room_id in self.rooms or "@archive-" in room_id:
                continue
            try:
                self._create_context(
                    room_id,
                    str(row.get("title") or room_id),
                    owner_id=str(row.get("owner_id") or ""),
                    owner_name=str(row.get("owner_name") or ""),
                )
            except ValueError as exc:
                log.warning("ROOM_RESTORE_SKIP room=%s: %s", room_id, exc)
                continue
            restored += 1
        if restored:
            log.info("ROOM_RESTORE persisted=%d", restored)

    def _ctx_for(self, room_id: str) -> RoomContext:
        ctx = self.rooms.get(room_id)
        if ctx is None:
            raise ProtocolError(E_ROOM_NOT_FOUND)
        return ctx

    def _ctx_for_msg(self, msg: dict) -> RoomContext:
        return self._ctx_for(str(msg.get("room_id") or ""))

    def _ctx_of_conn(self, conn) -> RoomContext | None:
        room_id = getattr(conn, "room_id", None) or self.default_room_id
        return self.rooms.get(room_id)

    def _session_for_conn(self, conn):
        ctx = self._ctx_of_conn(conn)
        return ctx.registry.get_by_conn(conn) if ctx is not None else None

    # 单房间调用方（测试 / 旧脚本）兼容：以下属性都指向默认房间上下文。
    @property
    def room(self) -> RoomManager:
        return self._default_ctx().room

    @property
    def stats(self) -> StatsAggregator:
        return self._default_ctx().stats

    @stats.setter
    def stats(self, value: StatsAggregator) -> None:
        self._default_ctx().stats = value

    @property
    def registry(self) -> SessionRegistry:
        return self._default_ctx().registry

    @property
    def _last_qid(self) -> str:
        return self._default_ctx().last_qid

    @_last_qid.setter
    def _last_qid(self, value: str) -> None:
        self._default_ctx().last_qid = value

    # ------------------------------------------------------------------ custom questions（教师上传/编辑）
    def _load_question_customizations(self) -> None:
        """逐房间应用教师对题目的修改与删除，并装回自定义题目。

        顺序：内置题（config）→ 删除墓碑 → 自定义题 → 编辑覆盖；
        单行非法只跳过并告警；**读取本身失败则向上抛出、中止启动**（G14）：
        静默降级会把删除墓碑当作不存在，让已删除的题从 config 复活。
        """
        for ctx in list(self.rooms.values()):
            self._load_room_customizations(ctx)

    def _load_room_customizations(self, ctx: RoomContext) -> None:
        edits = self.store.load_question_edits(ctx.room_id)

        deleted = {row["qid"] for row in edits if row["deleted"]}
        overrides = {row["qid"]: row for row in edits if not row["deleted"]}
        for qid in deleted:
            ctx.removed_qids.add(qid)
            ctx.room.remove_question(qid)

        rows = self.store.load_custom_questions(ctx.room_id)
        for row in rows:
            if row["qid"] in deleted:
                continue
            if row["qid"] in {question.qid for question in ctx.room.all_questions()}:
                continue
            try:
                ctx.room.add_question(row)
            except ValueError as exc:
                log.warning("CUSTOM_SKIP room=%s qid=%s: %s", ctx.room_id, row.get("qid"), exc)
                continue
            ctx.custom_qids.add(str(row["qid"]))

        # 编辑覆盖最后应用（内置题与自定义题同口径）
        for qid, row in overrides.items():
            try:
                ctx.room.update_question(qid, row)
            except (ValueError, ProtocolError) as exc:
                log.warning("QUESTION_EDIT_SKIP room=%s qid=%s: %s", ctx.room_id, qid, exc)

        if ctx.custom_qids:
            log.info(
                "CUSTOM_RESTORE room=%s custom=%d deleted=%d edited=%d",
                ctx.room_id,
                len(ctx.custom_qids),
                len(deleted),
                len(overrides),
            )

    def _question_payloads(self, ctx: RoomContext) -> list[dict]:
        """教师端全量题目快照（含编辑后的内置题），用于重连/重启后校准题目条。"""
        return [
            {
                "qid": question.qid,
                "qtype": question.qtype,
                "stem": question.stem,
                "options": list(question.options),
                "correct": question.correct,
                "accept": list(question.accept),
                "duration_s": question.duration_s,
                "state": question.state,
            }
            for question in ctx.room.all_questions()
        ]

    def _next_custom_qid(self, ctx: RoomContext) -> str:
        """分配 Q<n>：取现有/已删除题号最大数字 +1，并跳过已占用号。"""
        used = {question.qid for question in ctx.room.all_questions()} | ctx.removed_qids
        max_n = 0
        for qid in used:
            match = re.fullmatch(r"Q(\d+)", qid)
            if match:
                max_n = max(max_n, int(match.group(1)))
        index = max_n + 1
        while f"Q{index}" in used:
            index += 1
        return f"Q{index}"

    # ------------------------------------------------------------------ startup recovery（W5）
    def _recover(self) -> None:
        """启动恢复：`config.json` 是内容权威，DB 是状态权威（方案 §2.3）。

        只重建内存，不重放 INSERT；重复提交仍由唯一索引裁决。
        提交序号 `seq` 全库连续，因此只在全部房间恢复完成后初始化一次。
        """
        max_seq = self.store.max_seq()
        self._seq = itertools.count(max_seq + 1)
        for ctx in list(self.rooms.values()):
            self._recover_room(ctx, max_seq)

    def _recover_room(self, ctx: RoomContext, max_seq: int = 0) -> None:
        started_ms = int(time.time() * 1000)
        now_ms = messages.now_ts()
        config_qids = {question.qid for question in ctx.room.all_questions()}

        rows_by_qid = {row["qid"]: row for row in self.store.load_questions(ctx.room_id)}
        live = closed = draft = expired = orphans = submissions = 0
        for qid, row in rows_by_qid.items():
            if qid not in config_qids:
                orphans += 1
                log.warning(
                    "RESTORE_ORPHAN room=%s qid=%s state=%s"
                    "（config 无此题，不实例化，保留在库中供 CSV）",
                    ctx.room_id,
                    qid,
                    row["state"],
                )
                continue
            outcome = ctx.room.restore_one(
                qid,
                row["state"],
                row["started_at"],
                row["closed_at"],
                now_ms=now_ms,
                duration_s=row.get("duration_s"),
            )
            history = self.store.load_submissions(ctx.room_id, qid)
            ctx.stats.restore(qid, history)
            submissions += len(history)
            if outcome == "live":
                live += 1
            elif outcome == "expired":
                expired += 1
                # 复用现成收卷路径：落库 + 回填 is_correct + 统计口径一致；registry 为空，广播等价于不发
                self._finish_question(ctx, ctx.room.get(qid), reason="restart_expired")
            elif outcome == "closed":
                closed += 1
            else:
                draft += 1

        room_state = ctx.room.recompute_state()
        latest = max(
            (question for question in ctx.room.all_questions() if question.started_at is not None),
            key=lambda question: question.started_at,
            default=None,
        )
        ctx.last_qid = latest.qid if latest else ""
        # 只有「发过题或收过卷（含提交）」才算有上一轮课堂进度；全是 DRAFT 的库不打扰教师。
        ctx.restored_history = bool(
            any(row["state"] != "DRAFT" for row in rows_by_qid.values()) or submissions > 0
        )

        for live_question in ctx.room.live_questions():
            if live_question.deadline_ts is None:
                continue
            self.timer.cancel(ctx.timer_key(live_question.qid))
            self.timer.schedule_at(
                live_question.deadline_ts,
                lambda qid=live_question.qid, room_id=ctx.room_id: self._on_deadline(
                    qid, room_id=room_id
                ),
                key=ctx.timer_key(live_question.qid),
            )

        log.info(
            "RESTORE room=%s questions=%d live=%d closed=%d draft=%d expired=%d orphans=%d "
            "submissions=%d max_seq=%d NULL_CORRECT=%d room_state=%s elapsed_ms=%d",
            ctx.room_id,
            len(config_qids),
            live,
            closed,
            draft,
            expired,
            orphans,
            submissions,
            max_seq,
            self.store.null_correct_count(ctx.room_id),
            room_state,
            int(time.time() * 1000) - started_ms,
        )

    @property
    def default_room_available(self) -> bool:
        """默认入口是否可用（v1.24：默认房间被墓碑删除时为 False，启动日志会告警）。"""
        return self.default_room_id in self.rooms

    @property
    def conn_thread_count(self) -> int:
        """当前连接线程数（只读，供压测脚本与日志采样；不影响行为）。"""
        with self._threads_lock:
            return len(self._conn_threads)

    # ------------------------------------------------------------------ life cycle
    def serve_forever(self) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            self._sock.bind((self.host, self.port))
            self._sock.listen(self.backlog)
        except (OSError, OverflowError) as exc:
            # OverflowError：端口越界（bind 校验 0~65535）。__init__ 已拦一次，
            # 这里兜住「运行期直接改 self.port」的情况，别让它变成裸 traceback。
            log.error("无法监听 %s:%s（端口被占用或非法）: %s", self.host, self.port, exc)
            self._sock.close()
            self._sock = None
            raise
        self._sock.settimeout(1.0)

        self._running = True
        self.timer.start()
        self._stats_stop.clear()
        self._stats_thread = threading.Thread(
            target=self._stats_flush_loop, name="stats-coalescer", daemon=True
        )
        self._stats_thread.start()
        threading.Thread(target=self._heartbeat_loop, name="heartbeat-monitor", daemon=True).start()
        if self.discovery is not None and self.rooms:
            self.discovery.start()
        elif self.discovery is not None:
            log.info("DISCOVERY_SKIP：当前没有任何房间，暂不广播发现信息")
        log.info("ClassLive Server started, listening on %s", self.port)
        default_ctx = self.rooms.get(self.default_room_id)
        if default_ctx is None:
            # 不能让「default=demo-room questions=0」这种日志掩盖「默认房间其实不存在」
            log.error(
                "rooms=%d default=%s 不存在；现有房间=%s sqlite=%s；"
                "默认入口将回 1001，请用 --room 或从教师端大厅选择房间",
                len(self.rooms),
                self.default_room_id,
                sorted(self.rooms) or "（无：请在教师端点「新建房间」）",
                self.store.db_path,
            )
        else:
            log.info(
                "rooms=%d default=%s questions=%d sqlite=%s",
                len(self.rooms),
                self.default_room_id,
                len(default_ctx.room.all_questions()),
                self.store.db_path,
            )
        if self.max_rooms > 0 and len(self.rooms) >= self.max_rooms:
            log.warning(
                "ROOM_LIMIT_REACHED rooms=%d max_rooms=%d：新建房间会被拒绝（1013）",
                len(self.rooms),
                self.max_rooms,
            )

        try:
            while self._running:
                try:
                    client_sock, addr = self._sock.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                with self._threads_lock:
                    pending_auth = sum(1 for c in self._conns if c.student_id is None)
                    total_conns = len(self._conns)
                if total_conns >= self.max_connections:
                    log.warning(
                        "拒绝连接 addr=%s:%s：连接数已达上限 %d",
                        addr[0],
                        addr[1],
                        self.max_connections,
                    )
                    try:
                        client_sock.close()
                    except OSError:
                        pass
                    continue
                if pending_auth >= self.max_pending_auth:
                    # G1：预认证连接上限，避免大量只连不 JOIN 的连接耗尽线程/句柄。
                    log.warning(
                        "拒绝连接 addr=%s:%s：未认证连接数已达上限 %d",
                        addr[0],
                        addr[1],
                        self.max_pending_auth,
                    )
                    try:
                        client_sock.close()
                    except OSError:
                        pass
                    continue
                conn = Connection(client_sock, addr, self.room_id)
                log.info("TCP_ACCEPT addr=%s:%s", addr[0], addr[1])
                thread = threading.Thread(
                    target=self._connection_main,
                    args=(conn,),
                    name=f"conn-{addr[1]}",
                    daemon=True,
                )
                with self._threads_lock:
                    self._conns.add(conn)
                    self._conn_threads.add(thread)
                thread.start()
        finally:
            self.shutdown()

    def shutdown(self) -> None:
        """幂等关闭：即使从未成功启动（bind 失败），也要释放 Store 等资源。"""
        with self._shutdown_lock:
            if self._shutdown_done:
                return
            self._shutdown_done = True
        self._running = False
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

        if self.discovery is not None:
            self.discovery.stop()
            self.discovery = None
        self._stats_stop.set()
        if self._stats_thread is not None:
            self._stats_thread.join(timeout=2.0)
            self._stats_thread = None
        for ctx in list(self.rooms.values()):
            ctx.registry.close()
        self.timer.stop()
        with self._threads_lock:
            threads = list(self._conn_threads)
        for thread in threads:
            thread.join(timeout=1.0)
        self.store.close()
        log.info("ClassLive Server stopped")

    # ------------------------------------------------------------------ connections
    def _connection_main(self, conn: Connection) -> None:
        try:
            conn.recv_loop(self._on_message)
        finally:
            ctx = self._ctx_of_conn(conn)
            session = ctx.registry.remove_conn(conn) if ctx is not None else None
            conn.close()
            with self._threads_lock:
                self._conns.discard(conn)
                self._lobby_conns.discard(conn)
                self._conn_threads.discard(threading.current_thread())
                active = len(self._conn_threads)
            if session is not None and ctx is not None:
                log.info(
                    "LEAVE room=%s student_id=%s conn_threads=%d total_threads=%d",
                    ctx.room_id,
                    session.student_id,
                    active,
                    threading.active_count(),
                )
                self._broadcast_stats(ctx)
                if session.role == messages.ROLE_TEACHER:
                    # v1.19：老师关掉客户端/断线 → 学生端提示「当前老师不在线」
                    self._broadcast_presence(ctx)

    def _on_message(self, msg: dict, conn: Connection) -> None:
        ref_msg_id = msg.get("msg_id", "") if isinstance(msg, dict) else ""
        # v1.24：优先回显请求里的 room_id（未 JOIN 的连接还没有 conn.room_id），
        # 否则多房间场景下客户端会把「room-2 的报错」归到默认房间上。
        requested_room = str(msg.get("room_id") or "") if isinstance(msg, dict) else ""
        error_room = requested_room or getattr(conn, "room_id", None) or self.default_room_id
        try:
            messages.validate(msg)
            msg_type = msg["type"]

            # P0-4：令牌桶限流（真实 Connection 才有该方法；测试替身不做限流）。
            allow_message = getattr(conn, "allow_message", None)
            if allow_message is not None and not allow_message(msg_type):
                raise ProtocolError(E_RATE_LIMITED)

            session = self._session_for_conn(conn)
            if session is not None:
                self._ctx_of_conn(conn).registry.touch(session.student_id)

            # JOIN 可以携带任意房间号（进入 / 切换房间），因此先于房间校验处理。
            if msg_type == messages.JOIN:
                self._on_join(msg, conn)
                return
            if msg_type == messages.PING:
                self._on_ping(msg, conn)
                return

            # v1.13 房间管理：msg.room_id 表示目标房间，不要求连接已在该房间。
            if msg_type in (messages.ROOM_LIST, messages.ROOM_CREATE, messages.ROOM_CLOSE):
                self._on_room_admin(msg, conn, session)
                return

            if session is None:
                raise ProtocolError(E_AUTH_FAILED, "发送业务消息前必须先 JOIN")

            ctx = self._ctx_for_msg(msg)
            if ctx.registry.get_by_conn(conn) is not session:
                # 业务消息的 room_id 必须与连接当前所在房间一致，否则回 1006：
                # 防止已加入 A 房间的连接把 SUBMIT / Q_START 打进 B 房间。
                raise ProtocolError(E_ROOM_NOT_FOUND)

            if msg_type == messages.SUBMIT:
                self._on_submit(msg, session)
            elif msg_type == messages.RESYNC:
                self._on_resync(msg, session)
            elif msg_type == messages.Q_START:
                self._on_q_start(msg, session)
            elif msg_type == messages.Q_BATCH:
                self._on_q_batch(msg, session)
            elif msg_type == messages.Q_CLOSE:
                self._on_q_close(msg, session)
            elif msg_type == messages.Q_DEFINE:
                self._on_q_define(msg, session)
            elif msg_type == messages.Q_DELETE:
                self._on_q_delete(msg, session)
            elif msg_type == messages.ROOM_NEW:
                self._on_room_new(msg, session)
            elif msg_type == messages.CHAT_SEND:
                self._on_chat_send(msg, session)
            elif msg_type == messages.CHAT_MUTE:
                self._on_chat_mute(msg, session)
            elif msg_type == messages.CHAT_HISTORY:
                self._on_chat_history(msg, session)
            else:
                raise ProtocolError(E_BAD_REQUEST, f"服务端不接收消息类型 {msg_type}")
        except ProtocolError as exc:
            log.info(
                "PROTOCOL_ERROR ref=%s type=%s student=%s code=%s msg=%s",
                ref_msg_id,
                msg.get("type", "?") if isinstance(msg, dict) else "?",
                getattr(conn, "student_id", None),
                exc.code,
                exc.msg,
            )
            conn.send(messages.make_error(exc.code, exc.msg, error_room, ref_msg_id))
        except Exception:
            log.exception("未处理异常 ref=%s", ref_msg_id)
            conn.send(messages.make_error(E_BAD_REQUEST, "服务端内部错误", error_room, ref_msg_id))

    # ------------------------------------------------------------------ persist（锁外，失败只记日志）
    def _persist_student(self, ctx: RoomContext, session) -> None:
        try:
            self.store.touch_student(
                ctx.room_id,
                session.student_id,
                session.display_name(),
                int(session.joined_ts * 1000),
                messages.now_ts(),
            )
        except Exception:
            log.warning("students 落库失败 room=%s student_id=%s", ctx.room_id, session.student_id, exc_info=True)

    def _persist_room_state(self, ctx: RoomContext) -> None:
        try:
            self.store.save_room_state(
                ctx.room_id,
                ctx.room.title,
                ctx.room.state,
                owner_id=ctx.owner_id,
                owner_name=ctx.owner_name,
            )
        except Exception:
            log.warning("rooms 落库失败 room=%s", ctx.room_id, exc_info=True)
            self._alert_persist_failure(ctx, "room_state")

    def _persist_question_state(self, ctx: RoomContext, question) -> None:
        try:
            self.store.save_question_state(
                ctx.room_id,
                question.qid,
                question.state,
                question.started_at,
                question.closed_at,
                stem=question.stem,
                options=question.options,
                correct=question.correct,
                duration_s=question.duration_s,
            )
        except Exception:
            log.warning("questions 落库失败 room=%s qid=%s", ctx.room_id, question.qid, exc_info=True)
            self._alert_persist_failure(ctx, "question_state", question.qid)

    def _alert_persist_failure(self, ctx: RoomContext, what: str, qid: str = "") -> None:
        self._alert_failure(ctx, "persist_failed", f"{what} 状态写入数据库失败", qid)

    def _alert_read_failure(self, ctx: RoomContext, what: str, qid: str = "") -> None:
        self._alert_failure(ctx, "read_failed", f"{what} 读取数据库失败", qid)

    def _alert_failure(self, ctx: RoomContext, kind: str, what: str, qid: str = "") -> None:
        """S5 / 复测 A1：持久化或读取失败不能只写日志（否则被当成「没有数据」）。

        做两件事：落一条可查询的审计事件（`persist_failed` / `read_failed`），并向
        教师端广播 **1011**（与 1009「请求格式错误」区分），让 UI 能显示可执行告警。
        """
        name = ("persist_failed", "read_failed")
        event_kind = kind if kind in name else "persist_failed"
        try:
            self.store.log_event(
                ctx.room_id, event_kind, qid=qid, detail={"what": what}
            )
        except Exception:
            log.warning("%s 审计写失败", event_kind, exc_info=True)
        text = (
            f"{what}（{qid}）。当前进度可能在重启后丢失，请检查磁盘/数据库"
            if event_kind == "persist_failed"
            else f"{what}（{qid}）。统计/导出结果可能不完整，请检查数据库"
        )
        self._broadcast(
            messages.make_error(E_PERSIST_FAILED, text, ctx.room_id),
            ctx,
            role=messages.ROLE_TEACHER,
        )

    # ------------------------------------------------------------------ handlers
    def _on_join(self, msg: dict, conn: Connection) -> None:
        room_id = msg["room_id"]
        ctx = self._ctx_for(room_id)
        student_id = msg["student_id"]
        token = msg["token"]
        role = msg["role"]
        nickname = msg["nickname"]

        # 已加入课堂的连接不再属于大厅：停止向它推送房间列表（学生重新退出后可再拉一次）
        if getattr(conn, "lobby", False):
            setattr(conn, "lobby", False)
            with self._threads_lock:
                self._lobby_conns.discard(conn)

        if role == messages.ROLE_TEACHER and self.teacher_token and token != self.teacher_token:
            # R13：启用教师凭证后，学生自报 teacher 角色也必须带对 token，否则可越权发题/收卷。
            log.warning("教师凭证校验失败 student_id=%s", student_id)
            raise ProtocolError(E_AUTH_FAILED, "教师凭证无效")

        # v1.24：可选课堂口令。只拦「没有 config 的客户端」，不解决同班同学互相冒名。
        if role == messages.ROLE_STUDENT and self.student_code:
            if str(msg.get("code") or "") != self.student_code:
                log.warning("课堂口令校验失败 student_id=%s", student_id)
                raise ProtocolError(E_AUTH_FAILED, "课堂口令不正确，请向老师确认")

        # v1.23 决策 1：一个房间同时只允许一位老师在线。
        # 同号重连/接管不拦（student_id 相同），DEAD 会话也不算在线，避免断线老师把房间锁死。
        if (
            role == messages.ROLE_TEACHER
            and self.single_teacher_per_room
            and student_id not in self.extra_teacher_ids
        ):
            for other in ctx.registry.by_role(messages.ROLE_TEACHER):
                # 同号重连/接管不算冲突；DEAD 会话也不算在线；
                # 演示面板这类观测者（extra_teacher_ids）不占「主讲老师」名额。
                if (
                    other.student_id == student_id
                    or other.conn_state == CONN_DEAD
                    or other.student_id in self.extra_teacher_ids
                ):
                    continue
                log.warning(
                    "TEACHER_CONFLICT room=%s new=%s online=%s",
                    room_id,
                    student_id,
                    other.student_id,
                )
                raise ProtocolError(
                    E_ROLE_FORBIDDEN,
                    f"本房间已有老师 {other.display_name()} 在线，请等待其退出后再进入",
                )

        # 同一连接换房：先在新房间完成全部校验与建会话，成功后才离开旧房间。
        # 反过来（先摘旧会话再校验）会在换房失败时把连接留在“两边都不属于”的死状态。
        old_room_id = getattr(conn, "room_id", None)
        switching = bool(old_room_id) and old_room_id != room_id

        registry = ctx.registry
        existing = registry.get(student_id)
        # 教师允许多标签页接管同一会话；学生必须持有原 token（否则任意 token 可冒用学号），
        # 除非显式开启 server.allow_student_takeover（教室演示用）。
        allow_takeover = role != messages.ROLE_STUDENT or self.allow_student_takeover
        if existing is not None:
            if existing.role != role:
                raise ProtocolError(E_AUTH_FAILED, "同一学号不能切换角色")

            old_conn = existing.conn
            if registry.token_matches(student_id, token):
                # 同号同 token：认领旧会话（session_id 不变，状态 RECONNECTED）。
                # 干净断开后会话在保留期内仍存在，因此这条路径对关窗口/进程被杀同样成立。
                if not registry.rebind(student_id, token, conn):
                    raise ProtocolError(E_AUTH_FAILED)
                if old_conn is not conn:
                    old_conn.close()
                session = registry.get(student_id)
                log.info(
                    "RECONNECT room=%s student_id=%s role=%s session=%s",
                    room_id,
                    student_id,
                    role,
                    session.session_id,
                )
            else:
                if existing.conn_state == CONN_DEAD:
                    log.info(
                        "TAKEOVER room=%s student_id=%s role=%s old_session=%s",
                        room_id,
                        student_id,
                        role,
                        existing.session_id,
                    )
                # bind 内部再判一次「旧会话是否 DEAD + 是否允许接管」，并把配额检查
                # 与落表放进同一把锁，避免并发 JOIN 突破 max_room_students。
                registry.bind(
                    student_id,
                    token,
                    conn,
                    nickname=nickname,
                    role=role,
                    max_students=self.max_room_students,
                    allow_takeover=allow_takeover,
                )
                session = registry.get(student_id)
                log.info(
                    "JOIN room=%s student_id=%s role=%s session=%s",
                    room_id,
                    student_id,
                    role,
                    session.session_id,
                )
        else:
            registry.bind(
                student_id,
                token,
                conn,
                nickname=nickname,
                role=role,
                max_students=self.max_room_students,
                allow_takeover=allow_takeover,
            )
            session = registry.get(student_id)
            log.info(
                "JOIN room=%s student_id=%s role=%s nickname=%s session=%s",
                room_id,
                student_id,
                role,
                nickname,
                session.session_id,
            )

        if switching:
            old_ctx = self.rooms.get(old_room_id)
            if old_ctx is not None and old_ctx.registry is not registry:
                removed = old_ctx.registry.remove_conn(conn)
                if removed is not None:
                    log.info(
                        "ROOM_SWITCH student_id=%s from=%s to=%s",
                        student_id,
                        old_room_id,
                        room_id,
                    )
                    self._broadcast_stats(old_ctx)
        conn.room_id = room_id

        if session is None or session.conn is not conn:
            # 并发首次 JOIN：另一条连接已先绑定同一 student_id，本连接必须立即关闭，
            # 否则会留下脱离会话管理的已认证连接（线程 + fd 永久泄漏）。
            conn.close()
            raise ProtocolError(E_AUTH_FAILED, "会话已被其他连接接管")

        conn.student_id = student_id
        conn.session_id = session.session_id
        conn.role = role

        self._persist_student(ctx, session)

        welcome_fields = {
            "session_id": session.session_id,
            "server_ts": messages.now_ts(),
            "heartbeat_s": self.heartbeat_interval_s,
            "room_state": ctx.room.state,
            "restored": ctx.restored_history,
            "last_qid": ctx.last_qid,
            # v1.19：学生端首屏据此提示「当前老师不在线」
            "teacher_online": self._teacher_online(ctx),
            # v1.23 聊天首屏状态：旧客户端读到未知字段会忽略，不影响答题
            "chat_enabled": bool(self.chat_enabled and ctx.chat is not None),
            "chat_max_chars": ctx.chat.max_chars if ctx.chat is not None else 0,
            "chat_can_broadcast": bool(
                role == messages.ROLE_TEACHER
                or (ctx.chat is not None and ctx.chat.student_can_broadcast)
            ),
            "chat_mute_all": bool(ctx.chat is not None and ctx.chat.mute_all),
            "chat_locked": ctx.room.live_question() is not None,
            "chat_muted": bool(
                ctx.chat is not None
                and role == messages.ROLE_STUDENT
                and ctx.chat.is_muted(student_id)
            ),
        }
        if role == messages.ROLE_TEACHER:
            # 重启/重连后教师端据此校准题目条（含删除与编辑结果）；学生端不需要题面清单
            welcome_fields["questions"] = self._question_payloads(ctx)
        conn.send(messages.make(messages.WELCOME, room_id, **welcome_fields))
        if role == messages.ROLE_TEACHER and ctx.chat is not None:
            # 教师端重连后需要完整的单人禁言名单，否则「禁言当前学生」会显示成未禁言。
            # 只发这一条连接，不惊动房间里的学生。
            conn.send(
                messages.make(
                    messages.CHAT_STATE,
                    room_id,
                    **self._chat_state_for(ctx, session),
                )
            )

        live_questions = ctx.room.live_questions()
        if len(live_questions) > 1:
            # 批量发题：补发整批题面；学生端据此从第一道未答题开始顺序作答
            submitted_qids = None
            if role == messages.ROLE_STUDENT:
                submitted_qids = [
                    question.qid
                    for question in live_questions
                    if ctx.stats.has_submitted(question.qid, student_id)
                ]
                registry.set_state(student_id, STATE_ANSWERING)
            conn.send(
                self._batch_started_payload(
                    ctx,
                    live_questions,
                    submitted_qids,
                    shuffle_for=student_id if (role == messages.ROLE_STUDENT and ctx.batch_shuffle) else "",
                )
            )
        elif live_questions:
            # 中途加入的老师/学生都要补发当前题目；老师端据此恢复题干与倒计时
            conn.send(self._q_started_payload(ctx, live_questions[0]))
            if role == messages.ROLE_STUDENT:
                registry.set_state(student_id, STATE_ANSWERING)
        # 无 LIVE 题时不补发任何已收卷题：学生端在没有收到 Q_STARTED 的情况下
        # 不应出现「已收卷 / 本题未提交 / 正确答案」，否则老师未发题也会显示上一题结果。
        if role == messages.ROLE_TEACHER:
            # 教师重启/重连后为每道已发过的题补一条 STATS：点开旧题仍能看到最终票数，
            # 并让题目条上的「已收卷」状态与数字一致（学生端不会收到）。
            for question in ctx.room.all_questions():
                if question.state != Q_DRAFT:
                    self._send_stats(room_id, question.qid)

        # 审计（锁外、fire-and-forget）：重连也记，用于复盘「谁什么时候回来」
        self.store.log_event(
            ctx.room_id,
            "join",
            student_id=student_id,
            detail={"role": role, "nickname": nickname, "session_id": session.session_id},
        )

        self._broadcast_stats(ctx)
        if role == messages.ROLE_TEACHER:
            # v1.19：老师上线 → 房间里的学生立刻取消「当前老师不在线」提示
            self._broadcast_presence(ctx)

    def _check_room_quota(self, ctx: RoomContext, role: str) -> None:
        """每房间在线学生配额；教师不计入，0 表示不限制。"""
        if role != messages.ROLE_STUDENT or self.max_room_students <= 0:
            return
        if ctx.registry.online_count(messages.ROLE_STUDENT) >= self.max_room_students:
            raise ProtocolError(
                E_ROOM_FULL,
                f"房间 {ctx.room_id} 在线学生已达上限 {self.max_room_students}，请加入其他房间",
            )

    def _on_ping(self, msg: dict, conn: Connection) -> None:
        # 活跃时间已由 _on_message 的 registry.touch 统一刷新，此处只回 PONG；
        # 仍校验房间存在：房间被关闭后继续向旧房间心跳应得到 1001，客户端据此停止重连。
        self._ctx_for_msg(msg)
        conn.send(messages.make(messages.PONG, msg["room_id"], server_ts=messages.now_ts()))

    def _on_submit(self, msg: dict, session) -> None:
        if session.role != messages.ROLE_STUDENT:
            raise ProtocolError(E_ROLE_FORBIDDEN, "只有学生可以提交答案")

        ctx = self._ctx_for_msg(msg)
        qid = msg["qid"]
        answer = msg["answer"]
        nonce = msg["nonce"]
        shape = "list" if isinstance(answer, list) else "str"

        # 判定与落库必须在同一把房间锁内完成：收卷在同一把锁上，二者串行，
        # 因此不会出现「已 CLOSED 但仍按陈旧 LIVE 接受提交」的窗口。
        # 锁内只做「校验 + 判分 + 落库 + 计数」；审计、回包、广播全部移到锁外，
        # 避免把提交 P99 绑在房间锁上（W5 方案 §2.4.3 红线 1）。
        # 截止时间由 submit_window 在持锁后重新采集，杜绝锁外旧时间戳判定。
        is_correct = False
        score = 0.0
        seq = 0
        inserted = False
        counts: dict = {}
        with ctx.room.submit_window(qid) as (question, now_ms):
            if getattr(session, "conn_state", CONN_OPEN) == CONN_DEAD:
                # 新建课堂会保留旧 TCP 但把会话标 DEAD；锁内再查一次，
                # 阻止重置前已通过外层校验、重置后才拿到锁的迟到 SUBMIT。
                raise ProtocolError(E_AUTH_FAILED, "课堂已重建，请重新加入")
            # 语义校验（1007）留在 room：messages 层只有形状、拿不到题型
            ctx.room.validate_answer(qid, answer)
            score = ctx.room.judge_score(qid, answer)
            # 全对才计入「判对人数」；多选漏选只影响 avg_score，不污染 correct_count。
            is_correct = score >= 1.0 - 1e-9

            seq = next(self._seq)
            inserted = self.store.insert_submission(
                ctx.room_id,
                qid,
                session.student_id,
                answer,
                nonce,
                now_ms,
                seq,
                is_correct=is_correct,
                score=score,
            )
            if inserted:
                accepted, counts = ctx.stats.on_submit(
                    qid, session.student_id, answer, is_correct=is_correct, score=score
                )

        if not inserted:
            record = self.store.get_submission(ctx.room_id, qid, session.student_id) or {}
            first_submit_ts = int(record.get("submit_ts", now_ms))
            session.conn.send(
                messages.make(messages.SUBMIT_DUP, ctx.room_id, qid=qid, first_submit_ts=first_submit_ts)
            )
            self.store.log_event(
                ctx.room_id,
                "submit_dup",
                qid=qid,
                student_id=session.student_id,
                detail={"first_submit_ts": first_submit_ts},
            )
            log.info(
                "SUBMIT_DUP room=%s qid=%s student=%s answer=%s nonce=%s",
                ctx.room_id,
                qid,
                session.student_id,
                answer,
                nonce,
            )
            return

        self.store.log_event(
            ctx.room_id,
            "submit",
            qid=qid,
            student_id=session.student_id,
            detail={"seq": seq, "is_correct": bool(is_correct), "shape": shape},
        )
        session.conn.send(
            messages.make(messages.SUBMIT_ACK, ctx.room_id, qid=qid, accepted=True, server_seq=seq)
        )
        ctx.registry.set_state(session.student_id, STATE_ANSWERED)
        log.info(
            "SUBMIT_ACK room=%s qid=%s student=%s answer=%s seq=%d counts=%s",
            ctx.room_id,
            qid,
            session.student_id,
            answer,
            seq,
            counts,
        )
        self._broadcast_stats(ctx, qid, coalesce=True)

    def _on_resync(self, msg: dict, session) -> None:
        ctx = self._ctx_for_msg(msg)
        snapshot = ctx.room.snapshot()
        qid = msg["qid"] or snapshot["qid"] or ctx.last_qid
        my_submission = (
            self.store.get_submission(ctx.room_id, qid, session.student_id) if qid else None
        )
        # v1.23：qid 与 deadline_ts 必须同源。学生带旧 qid（如已收卷的 Q1）而 Q2 正在 LIVE 时，
        # 以前会回「Q1 的题面 + Q2 的截止时间」，客户端据此判定的剩余时间完全是错的。
        deadline_ts = snapshot["deadline_ts"] if qid == snapshot["qid"] else None
        session.conn.send(
            messages.make(
                messages.RESYNC_STATE,
                ctx.room_id,
                room_state=ctx.room.state,
                qid=qid,
                deadline_ts=deadline_ts,
                my_submission=my_submission,
            )
        )
        log.info(
            "RESYNC room=%s student_id=%s qid=%s submitted=%s",
            ctx.room_id,
            session.student_id,
            qid or "-",
            my_submission is not None,
        )

    def _on_q_start(self, msg: dict, session) -> None:
        if session.role != messages.ROLE_TEACHER:
            raise ProtocolError(E_ROLE_FORBIDDEN, "只有老师可以发题")
        ctx = self._ctx_for_msg(msg)
        question = ctx.room.start_question(msg["qid"], duration_s=msg.get("duration_s"))
        ctx.last_qid = question.qid
        ctx.batch_shuffle = False

        # 锁外落库：start_question 已释放房间锁，写失败不影响业务
        self._persist_room_state(ctx)
        self._persist_question_state(ctx, question)

        self.store.log_event(
            ctx.room_id,
            "q_start",
            qid=question.qid,
            detail={
                "qtype": question.qtype,
                "deadline_ts": question.deadline_ts,
                "students": ctx.registry.online_count(),
            },
        )

        # v1.23：答题开始 → 学生端把频道输入框置灰（服务端仍会兜底拒绝）。
        # 先推状态再推题目：Q_STARTED 保持为本轮最后一条消息（既有客户端/测试依赖此顺序）。
        self._push_chat_state(ctx)
        self._broadcast(self._q_started_payload(ctx, question), ctx)
        for student in ctx.registry.students():
            if student.conn_state != CONN_DEAD:
                ctx.registry.set_state(student.student_id, STATE_ANSWERING)

        self.timer.cancel(ctx.timer_key(question.qid))
        self.timer.schedule_at(
            question.deadline_ts,
            lambda qid=question.qid, room_id=ctx.room_id: self._on_deadline(qid, room_id=room_id),
            key=ctx.timer_key(question.qid),
        )
        log.info(
            "Q_START room=%s qid=%s deadline_ts=%s duration_s=%s students=%d",
            ctx.room_id,
            question.qid,
            question.deadline_ts,
            question.duration_s,
            ctx.registry.online_count(),
        )
        self._broadcast_stats(ctx)

    def _on_q_batch(self, msg: dict, session) -> None:
        """教师批量发题：多题同时 LIVE，共用一个总时长，学生按顺序作答。"""
        if session.role != messages.ROLE_TEACHER:
            raise ProtocolError(E_ROLE_FORBIDDEN, "只有老师可以发题")
        ctx = self._ctx_for_msg(msg)
        questions = ctx.room.start_batch(list(msg["qids"]), msg["duration_s"])
        ctx.last_qid = questions[0].qid
        # v1.14：Q_BATCH.shuffle 单次覆盖；缺省沿用 config.room.shuffle_questions。
        # v1.23：显式传 null 等同缺省（此前 `"shuffle" in msg` + bool(None) 会把配置里的
        # shuffle_questions=true 静默改成不洗牌）。
        explicit_shuffle = msg.get("shuffle")
        shuffle = (
            self.shuffle_questions if explicit_shuffle is None else bool(explicit_shuffle)
        )
        ctx.batch_shuffle = shuffle

        self._persist_room_state(ctx)
        for question in questions:
            self._persist_question_state(ctx, question)
            self.timer.cancel(ctx.timer_key(question.qid))
            self.timer.schedule_at(
                question.deadline_ts,
                lambda qid=question.qid, room_id=ctx.room_id: self._on_deadline(qid, room_id=room_id),
                key=ctx.timer_key(question.qid),
            )
        for student in ctx.registry.students():
            if student.conn_state != CONN_DEAD:
                ctx.registry.set_state(student.student_id, STATE_ANSWERING)

        # 教师端始终看到规范顺序；学生端在 shuffle=true 时按「房间+学号+本批」稳定洗牌，
        # 重连补发会得到同一顺序，避免刷新后题目次序跳变。
        self._broadcast(
            self._batch_started_payload(ctx, questions),
            ctx,
            role=messages.ROLE_TEACHER,
        )
        for student in ctx.registry.students():
            if student.conn_state == CONN_DEAD:
                continue
            try:
                student.conn.send(
                    self._batch_started_payload(
                        ctx, questions, shuffle_for=student.student_id if shuffle else ""
                    )
                )
            except Exception:
                log.exception(
                    "批量发题下发失败 room=%s student_id=%s", ctx.room_id, student.student_id
                )
        self.store.log_event(
            ctx.room_id,
            "q_batch",
            qid=questions[0].qid,
            student_id=session.student_id,
            detail={
                "qids": [question.qid for question in questions],
                "duration_s": msg["duration_s"],
                "shuffle": shuffle,
            },
        )
        log.info(
            "Q_BATCH room=%s qids=%s deadline_ts=%s duration_s=%s students=%d",
            ctx.room_id,
            ",".join(question.qid for question in questions),
            questions[0].deadline_ts,
            msg["duration_s"],
            ctx.registry.online_count(),
        )
        self._broadcast_stats(ctx)
        # v1.23：批量发题同样进入 LIVE，学生频道置灰
        self._push_chat_state(ctx)

    def _batch_started_payload(
        self, ctx: RoomContext, questions, submitted_qids=None, *, shuffle_for: str = ""
    ) -> dict:
        ordered = list(questions)
        if shuffle_for:
            ordered = self._shuffled_questions(ctx, ordered, shuffle_for)
        fields = {
            "qids": [question.qid for question in ordered],
            "questions": [
                {
                    "qid": question.qid,
                    "qtype": question.qtype,
                    "stem": question.stem,
                    "options": list(question.options),
                }
                for question in ordered
            ],
            "deadline_ts": questions[0].deadline_ts,
            "server_ts": messages.now_ts(),
        }
        if submitted_qids is not None:
            fields["submitted_qids"] = submitted_qids
        return messages.make(messages.BATCH_STARTED, ctx.room_id, **fields)

    @staticmethod
    def _shuffled_questions(ctx: RoomContext, questions, student_id: str) -> list:
        """按学生稳定洗牌：同一房间、同一学生、同一批题在重连后得到相同顺序。

        以「房间号 + 学号 + 排序后的题号 + 本批截止时间」为种子，避免 `random`
        全局状态受并发请求影响；教师端不调用本方法，始终保留规范顺序。
        """
        base = sorted(questions, key=lambda question: question.qid)
        seed = "|".join(
            [
                ctx.room_id,
                student_id,
                ",".join(question.qid for question in base),
                str(base[0].deadline_ts if base else ""),
            ]
        )
        random.Random(seed).shuffle(base)
        return base

    def _on_q_close(self, msg: dict, session) -> None:
        if session.role != messages.ROLE_TEACHER:
            raise ProtocolError(E_ROLE_FORBIDDEN, "只有老师可以收卷")
        ctx = self._ctx_for_msg(msg)
        qid = msg["qid"]
        # 「是否 LIVE」与「关闭全部 LIVE」在同一把房间锁内完成：
        # 并发/重复收卷只有先到者成功，后到者回 1004，不会静默无回包。
        # 批量发题整批共享截止时间：任意一题收卷即整批结束。
        closed = ctx.room.close_live_questions(require_qid=qid)
        for question in closed:
            self.timer.cancel(ctx.timer_key(question.qid))
            self._finish_question(ctx, question, reason="manual")

    def _on_q_define(self, msg: dict, session) -> None:
        """教师上传或修改题目：不传 qid 为新建（服务端分配），传 qid 为修改。"""
        if session.role != messages.ROLE_TEACHER:
            raise ProtocolError(E_ROLE_FORBIDDEN, "只有老师可以上传题目")
        ctx = self._ctx_for_msg(msg)
        edit_qid = str(msg.get("qid") or "")
        definition = {
            "qid": edit_qid,  # 新建时在房间锁内分配（G9），此处仅占位
            "qtype": msg["qtype"],
            "stem": msg["stem"].strip(),
            "options": list(msg["options"]),
            "correct": msg["correct"],
            "accept": list(msg.get("accept") or []),
            "duration_s": msg["duration_s"],
        }
        if not 1 <= int(definition["duration_s"]) <= 3600:
            raise ProtocolError(E_BAD_REQUEST, "duration_s 必须是 1~3600 秒")

        if edit_qid:
            original = ctx.room.get(edit_qid)  # 不存在 → 1006
            before = {
                "qid": original.qid,
                "qtype": original.qtype,
                "stem": original.stem,
                "options": list(original.options),
                "correct": original.correct,
                "accept": list(original.accept),
                "duration_s": original.duration_s,
            }
            try:
                question = ctx.room.update_question(edit_qid, definition)
            except ValueError as exc:
                raise ProtocolError(E_BAD_REQUEST, f"题目修改不合法：{exc}") from exc
            try:
                # S2：edit / custom / question_state 三条写入同一事务，失败全回滚
                self.store.save_question_bundle(
                    ctx.room_id,
                    question.qid,
                    qtype=question.qtype,
                    stem=question.stem,
                    options=question.options,
                    correct=question.correct,
                    accept=list(question.accept),
                    duration_s=question.duration_s,
                    state=question.state,
                    started_at=question.started_at,
                    closed_at=question.closed_at,
                    is_custom=question.qid in ctx.custom_qids,
                )
            except Exception:
                try:
                    ctx.room.update_question(edit_qid, before)
                except Exception:
                    log.exception("题目修改回滚失败 qid=%s", edit_qid)
                log.exception("题目修改落库失败 qid=%s", edit_qid)
                self._alert_persist_failure(ctx, "question_edit", edit_qid)
                raise ProtocolError(E_PERSIST_FAILED, "题目修改保存失败：数据库写入失败")
            event_kind = "q_edit"
        else:
            # G9：题号分配与入库必须在同一临界区，避免两个教师并发拿到同一个 Q<n>
            with ctx.room.locked():
                definition["qid"] = self._next_custom_qid(ctx)
                try:
                    question = ctx.room.add_question(definition)
                except ValueError as exc:
                    raise ProtocolError(E_BAD_REQUEST, f"自定义题目不合法：{exc}") from exc
            try:
                self.store.save_question_bundle(
                    ctx.room_id,
                    question.qid,
                    qtype=question.qtype,
                    stem=question.stem,
                    options=question.options,
                    correct=question.correct,
                    accept=list(question.accept),
                    duration_s=question.duration_s,
                    state=question.state,
                    started_at=question.started_at,
                    closed_at=question.closed_at,
                    is_custom=True,
                )
            except Exception:
                ctx.room.remove_question(question.qid)
                log.exception("自定义题目落库失败 qid=%s", question.qid)
                self._alert_persist_failure(ctx, "question_define", question.qid)
                raise ProtocolError(E_PERSIST_FAILED, "自定义题目保存失败：数据库写入失败")
            ctx.custom_qids.add(question.qid)
            event_kind = "q_define"

        self.store.log_event(
            ctx.room_id,
            event_kind,
            qid=question.qid,
            student_id=session.student_id,
            detail={"qtype": question.qtype, "options": len(question.options)},
        )
        self._broadcast(
            messages.make(
                messages.Q_DEFINED,
                ctx.room_id,
                qid=question.qid,
                qtype=question.qtype,
                stem=question.stem,
                options=list(question.options),
                correct=question.correct,
                accept=list(question.accept),
                duration_s=question.duration_s,
            ),
            ctx,
            role=messages.ROLE_TEACHER,
        )
        log.info(
            "%s room=%s qid=%s qtype=%s options=%d duration_s=%s by=%s",
            event_kind.upper(),
            ctx.room_id,
            question.qid,
            question.qtype,
            len(question.options),
            question.duration_s,
            session.student_id,
        )

    def _on_q_delete(self, msg: dict, session) -> None:
        """教师删除题目：仅允许未发题的题；写墓碑避免重启后被 config 复活。"""
        if session.role != messages.ROLE_TEACHER:
            raise ProtocolError(E_ROLE_FORBIDDEN, "只有老师可以删除题目")
        ctx = self._ctx_for_msg(msg)
        qid = msg["qid"]
        question = ctx.room.get(qid)  # 不存在 → 1006
        snapshot = {
            "qid": question.qid,
            "qtype": question.qtype,
            "stem": question.stem,
            "options": list(question.options),
            "correct": question.correct,
            "accept": list(question.accept),
            "duration_s": question.duration_s,
        }
        ctx.room.remove_question(qid, require_draft=True)
        try:
            self.store.mark_question_deleted(ctx.room_id, qid)
        except Exception:
            try:
                ctx.room.add_question(snapshot)
            except Exception:
                log.exception("删除题目回滚失败 qid=%s", qid)
            log.exception("删除题目落库失败 qid=%s", qid)
            self._alert_persist_failure(ctx, "question_delete", qid)
            raise ProtocolError(E_PERSIST_FAILED, "删除题目失败：数据库写入失败")

        ctx.removed_qids.add(qid)
        ctx.custom_qids.discard(qid)
        if ctx.last_qid == qid:
            ctx.last_qid = ""
        self.store.log_event(
            ctx.room_id,
            "q_delete",
            qid=qid,
            student_id=session.student_id,
            detail={"qtype": snapshot["qtype"]},
        )
        self._broadcast(
            # B8：删除通知同时发给学生——离线/重连的学生本地可能仍缓存该题，
            # 只发教师会让其重连后卡在「已删除的题」上且无提示。
            messages.make(messages.Q_REMOVED, ctx.room_id, qid=qid),
            ctx,
        )
        log.info("Q_DELETE room=%s qid=%s by=%s", ctx.room_id, qid, session.student_id)

    def _on_deadline(self, qid: str, room_id: str = "") -> None:
        # B9：检查与关闭同锁完成，并按题号校验——否则「手动收卷 Q1 → 发 Q2」之间
        # 已出堆的定时器会把刚 LIVE 的 Q2 一起收掉。批量题仍共享截止时间，
        # 由最先到点的定时器整批收卷，其余定时器随后因 require_qid 不 LIVE 被忽略。
        ctx = self.rooms.get(room_id or self.default_room_id)
        if ctx is None:
            return
        try:
            closed = ctx.room.close_live_questions(require_qid=qid)
        except ProtocolError:
            log.info("DEADLINE_IGNORED room=%s qid=%s: 题目已不在答题中", ctx.room_id, qid)
            return
        for question in closed:
            if question.qid != qid:
                # 当前 qid 的定时器已出堆，不能再 cancel（否则会残留在 _cancelled）
                self.timer.cancel(ctx.timer_key(question.qid))
            self._finish_question(ctx, question, reason="deadline")

    def _on_room_new(self, msg: dict, session) -> None:
        """教师新建课堂：**另开一个新房间**，旧房间原样留给还在线的学生。

        - 新房间号由服务端生成（`<旧房间>-2`、`-3`…），题库复制旧房间当前题目
          （含教师上传的自定义题），全部回到 DRAFT、统计归零；
        - 旧房间不归档、不重置：房间号、题目、提交与在线学生全部保留，
          学生仍算「在旧房间里」；
        - 通知：旧房间的学生收 `ROOM_RESET(new_room, next_room_id)`——只是提醒，
          要进老师的新房间必须自己先「退出房间」再「加入课堂」；
          教师端收 `ROOM_CREATED(<新房间>)` 后切到新房间（浏览器跳转 / 桌面端重连）。
        """
        if session.role != messages.ROLE_TEACHER:
            raise ProtocolError(E_ROLE_FORBIDDEN, "只有教师可以新建课堂")
        src = self._ctx_for_msg(msg)

        # 建房间与「无 LIVE 题」检查同锁：否则检查通过后另一线程可立即发题，
        # 老师会在还没切走的旧房间里发出新题，学生看到的提醒与实际房间不一致。
        with src.room.locked():
            live = src.room.live_question()
            if live is not None:
                raise ProtocolError(E_ROOM_LOCKED, f"题目 {live.qid} 仍在进行中，请先收卷再新建课堂")

            new_id, round_no = self._next_room_id(src.room_id)
            title = f"{src.room.title}（第 {round_no} 轮）"
            snapshot = [
                {
                    "qid": question.qid,
                    "qtype": question.qtype,
                    "stem": question.stem,
                    "options": list(question.options),
                    "correct": question.correct,
                    "accept": list(question.accept),
                    "duration_s": question.duration_s,
                }
                for question in src.room.all_questions()
            ]
            ctx = self._create_context(
                new_id,
                title,
                questions=snapshot,
                owner_id=src.owner_id or session.student_id,
                owner_name=src.owner_name or self._session_display_name(session),
            )
            try:
                self._seed_room_from(src, ctx)
                self._persist_room_state(ctx)
                for question in ctx.room.all_questions():
                    self._persist_question_state(ctx, question)
            except Exception:
                # 建房间失败不留下半成品：内存回退，教师端还留在旧房间
                with self._rooms_lock:
                    self.rooms.pop(new_id, None)
                log.exception("ROOM_NEW 建房间失败 room=%s", new_id)
                raise ProtocolError(E_PERSIST_FAILED, "新建课堂失败：数据库写入失败")

        self.store.log_event(
            src.room_id,
            "room_new",
            student_id=session.student_id,
            detail={"next_room_id": new_id, "title": title},
        )
        notice = messages.make(
            messages.ROOM_RESET,
            src.room_id,
            room_state=src.room.state,
            archived_room_id="",
            new_room=True,
            next_room_id=new_id,
            next_room_title=title,
        )
        # 学生只是被提醒：连接、会话与在线人数都不动，他们仍然在旧房间里
        self._broadcast(notice, src, role=messages.ROLE_STUDENT)
        # 教师端：告知新房间；浏览器跳 /teacher?room=<new>，桌面端重连到新房间
        self._broadcast(
            messages.make(
                messages.ROOM_CREATED,
                new_id,
                title=title,
                room_state=ctx.room.state,
                previous_room_id=src.room_id,
            ),
            src,
            role=messages.ROLE_TEACHER,
        )
        # 新房间也要出现在大厅/房间下拉框里，未加入的学生端同步可见
        self._push_room_list("new")
        log.info(
            "ROOM_NEW from=%s to=%s students_left=%d by=%s",
            src.room_id,
            new_id,
            src.registry.online_count(),
            session.student_id,
        )

    def _next_room_id(self, base: str) -> tuple[str, int]:
        """`<base>-2`、`<base>-3`… 取第一个未占用的房间号（内存与库都为空）。"""
        root = re.sub(r"-\d+$", "", base)[:56] or "room"
        index = 2
        while True:
            candidate = f"{root}-{index}"
            if messages.valid_room_id(candidate) and candidate not in self.rooms:
                try:
                    taken = self.store.load_room_state(candidate) is not None
                except Exception:
                    taken = False
                if not taken:
                    return candidate, index
            index += 1

    def _seed_room_from(self, src: RoomContext, ctx: RoomContext) -> None:
        """把旧房间的「非 config 题」与删除墓碑复制到新房间。

        内存里的新房间已带完整题库快照；这一步只保证**重启后**题面一致：
        config 之外的题目写进 `custom_questions`，config 里被删掉的题写墓碑。
        """
        bank_qids = {str(item.get("qid")) for item in self._question_bank}
        for question in ctx.room.all_questions():
            if question.qid in bank_qids:
                continue
            self.store.save_custom_question(
                ctx.room_id,
                question.qid,
                question.qtype,
                question.stem,
                list(question.options),
                question.correct,
                list(question.accept),
                question.duration_s,
            )
            ctx.custom_qids.add(question.qid)
        for qid in sorted(src.removed_qids & bank_qids):
            self.store.mark_question_deleted(ctx.room_id, qid)
            ctx.removed_qids.add(qid)

    @staticmethod
    def _session_display_name(session) -> str:
        """教师显示名（`Session.display_name()`）；测试替身没有该方法时退回学号。"""
        getter = getattr(session, "display_name", None)
        if callable(getter):
            return str(getter())
        return str(getattr(session, "nickname", "") or getattr(session, "student_id", "") or "")

    def _rooms_payload(self) -> list[dict]:
        """房间列表快照（教师端与大厅共用；只含公开元数据，不含题面与统计明细）。"""
        rooms: list[dict] = []
        for ctx in sorted(self.rooms.values(), key=lambda item: (item.owner_id, item.room_id)):
            live = ctx.room.live_question()
            rooms.append(
                {
                    "room_id": ctx.room_id,
                    "title": ctx.room.title,
                    "room_state": ctx.room.state,
                    "online": ctx.registry.online_count(),
                    "capacity": self.max_room_students,
                    "live_qid": live.qid if live else "",
                    "owner_id": ctx.owner_id,
                    "owner_name": ctx.owner_name,
                }
            )
        return rooms

    def _push_room_list(self, reason: str = "") -> None:
        """房间创建/删除后，把最新列表推给大厅订阅连接与所有教师端。

        未加入课堂的学生端（大厅订阅者）据此实时同步「有哪些房间」。
        """
        payload = messages.make(
            messages.ROOM_LIST_RESULT, self.default_room_id, rooms=self._rooms_payload()
        )
        with self._threads_lock:
            lobby = list(self._lobby_conns)
        for conn in lobby:
            if getattr(conn, "closed", False):
                with self._threads_lock:
                    self._lobby_conns.discard(conn)
                continue
            conn.send(payload)
        for ctx in list(self.rooms.values()):
            for session in ctx.registry.by_role(messages.ROLE_TEACHER):
                if session.conn_state != CONN_DEAD:
                    session.conn.send(payload)
        log.info("ROOM_LIST_PUSH reason=%s lobby=%d", reason, len(lobby))

    def _on_room_admin(self, msg: dict, conn, session) -> None:
        """v1.13/v1.18 房间管理：`ROOM_LIST` / `ROOM_CREATE` / `ROOM_CLOSE`。

        `msg.room_id` 在这里表示**目标房间**，而连接所在房间是 `conn.room_id`，
        因此这三类消息在 `_on_message` 中先于「连接房间一致性」校验处理。

        v1.18：
        - `ROOM_LIST` 允许**未 JOIN 的连接**调用（学生端大厅），该连接被登记为大厅订阅者，
          房间创建/删除时服务端主动推送最新列表；
        - `ROOM_CREATE` 记录创建者（owner），只有创建者才能 `ROOM_CLOSE` 删除自己建的房间。

        v1.19：
        - 内置房间（`owner_id` 为空，含 `config.room` 默认房间）也可以被教师删除，
          删除后写墓碑，重启不再从 config 复活；
        - 服务器一间房都没有时，未 JOIN 的教师连接也可以 `ROOM_CREATE`（首个房间的引导路径）。
        """
        msg_type = msg["type"]
        target = msg["room_id"]
        reply_room = getattr(conn, "room_id", None) or self.default_room_id

        if msg_type == messages.ROOM_LIST:
            if session is None:
                # 还没加入课堂的学生：登记为大厅订阅者，之后房间变化会主动推送
                setattr(conn, "lobby", True)
                with self._threads_lock:
                    self._lobby_conns.add(conn)
            conn.send(
                messages.make(messages.ROOM_LIST_RESULT, reply_room, rooms=self._rooms_payload())
            )
            return

        # v1.19：服务器一间房都没有时，教师端连 JOIN 都没得加（房间不存在）。
        # 此时允许「未加入的连接」直接建房：用可选 token 校验教师身份，归属信息由客户端带。
        if session is None:
            if msg_type != messages.ROOM_CREATE:
                raise ProtocolError(E_AUTH_FAILED, "发送业务消息前必须先 JOIN")
            if self.teacher_token and str(msg.get("token") or "") != self.teacher_token:
                raise ProtocolError(E_AUTH_FAILED, "教师凭证无效")
            owner_id = str(msg.get("owner_id") or "")
            owner_name = str(msg.get("owner_name") or "")
            reply_conn = conn
        else:
            if session.role != messages.ROLE_TEACHER:
                raise ProtocolError(E_ROLE_FORBIDDEN, "只有教师可以管理房间")
            owner_id = session.student_id
            owner_name = self._session_display_name(session)
            reply_conn = session.conn

        if msg_type == messages.ROOM_CREATE:
            with self._rooms_lock:
                if target in self.rooms:
                    raise ProtocolError(E_BAD_REQUEST, f"房间 {target} 已存在")
                # v1.24：房间数上限，避免反复新建导致内存/大厅列表无限膨胀。
                # 0 表示不限制；只拦新建，重启恢复不受影响。
                if self.max_rooms > 0 and len(self.rooms) >= self.max_rooms:
                    raise ProtocolError(
                        E_ROOM_FULL,
                        f"房间数已达上限 {self.max_rooms}，请先删除不再使用的房间",
                    )
                title = str(msg.get("title") or target)
                ctx = self._create_context(
                    target,
                    title,
                    owner_id=owner_id,
                    owner_name=owner_name,
                )
            try:
                self._load_room_customizations(ctx)
                self._persist_room_state(ctx)
                for question in ctx.room.all_questions():
                    self._persist_question_state(ctx, question)
            except Exception:
                # 建房间失败不留下半成品：内存与库一起回退
                with self._rooms_lock:
                    self.rooms.pop(target, None)
                log.exception("ROOM_CREATE 初始化失败 room=%s", target)
                raise ProtocolError(E_PERSIST_FAILED, "创建房间失败：数据库写入失败")
            # 同号房间重新建出来：撤销墓碑，重启后它仍按普通房间恢复
            try:
                self.store.clear_room_deleted(target)
            except Exception:
                log.warning("清除房间墓碑失败 room=%s", target, exc_info=True)
            self.store.log_event(
                target,
                "room_create",
                student_id=owner_id,
                detail={"title": title, "by_room": reply_room},
            )
            reply_conn.send(
                messages.make(
                    messages.ROOM_CREATED,
                    target,
                    title=title,
                    room_state=ctx.room.state,
                    owner_id=owner_id,
                    owner_name=owner_name,
                )
            )
            self._push_room_list("create")
            log.info("ROOM_CREATE room=%s title=%s by=%s", target, title, owner_id or "-")
            return

        # ROOM_CLOSE：归档后从内存移除。v1.19：内置房间（owner_id 为空，含默认房间）
        # 也允许删除；只有「别人创建的房间」才拒绝。
        ctx = self._ctx_for(target)
        if ctx.owner_id and ctx.owner_id != session.student_id:
            raise ProtocolError(E_ROLE_FORBIDDEN, "只能删除自己创建的房间")
        with ctx.room.locked():
            live = ctx.room.live_question()
            if live is not None:
                raise ProtocolError(
                    E_ROOM_LOCKED, f"题目 {live.qid} 仍在进行中，请先收卷再关闭房间"
                )
            base = f"{target}@archive-{time.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"
            archive_id = base
            suffix = 1
            while self.store.load_room_state(archive_id) is not None:
                suffix += 1
                archive_id = f"{base}-{suffix}"
            try:
                self.store.archive_room(target, archive_id)
            except Exception as exc:
                log.exception("ROOM_CLOSE 归档失败 room=%s archive=%s", target, archive_id)
                raise ProtocolError(E_PERSIST_FAILED, "关闭房间失败：旧记录归档出错") from exc
            # v1.19：记墓碑——内置房间（config 预置）删掉后，重启不能又被自动建回来
            self.store.mark_room_deleted(target)
        with self._rooms_lock:
            self.rooms.pop(target, None)
        for question in ctx.room.all_questions():
            self.timer.cancel(ctx.timer_key(question.qid))
        self.store.log_event(
            target,
            "room_close",
            student_id=session.student_id,
            detail={"archived_room_id": archive_id},
        )
        # v1.18：先通知房间里的所有人（学生端据此自动退出、回到未加入状态），再断开 TCP；
        # 否则学生只会看到「连接断开」，不知道房间已经被老师删掉。
        closed_msg = messages.make(messages.ROOM_CLOSED, target, archived_room_id=archive_id)
        self._broadcast(closed_msg, ctx)
        if reply_room != target:
            # 发起者在别的房间（从房间下拉框删别人的房不行，但删自己在另一边建的房可以）
            session.conn.send(closed_msg)
        ctx.registry.close()
        self._drop_stats_keys(target)
        self._push_room_list("close")
        log.info(
            "ROOM_CLOSE room=%s archived_to=%s by=%s", target, archive_id, session.student_id
        )

    # ------------------------------------------------------------------ chat（v1.23）
    @staticmethod
    def _chat_of(ctx: RoomContext) -> ChatManager:
        chat = ctx.chat
        if chat is None:
            raise ProtocolError(E_BAD_REQUEST, "本服务端未开启聊天")
        return chat

    @staticmethod
    def _chat_item_payload(item: dict, *, viewer_role: str = "") -> dict:
        """把内部记录（含 room_id/thread_id）裁成客户端可校验的 `CHAT_MESSAGE` 字段。

        匿名只对**学生**隐藏身份：老师端始终能看到真实学号，避免匿名骚扰无从追责。
        """
        data = {
            "seq": item["seq"],
            "scope": item["scope"],
            "sender_id": item["sender_id"],
            "sender_name": item["sender_name"],
            "sender_role": item["sender_role"],
            "to": item.get("to", ""),
            "text": item["text"],
            "mentions": list(item.get("mentions") or []),
            "anonymous": bool(item.get("anonymous")),
            "ts": item["ts"],
        }
        if data["anonymous"] and viewer_role == messages.ROLE_STUDENT:
            data["sender_id"] = ""
            data["sender_name"] = "匿名同学"
        return data

    def _on_chat_send(self, msg: dict, session) -> None:
        ctx = self._ctx_for_msg(msg)
        chat = self._chat_of(ctx)
        # N2：演示观测台保留发题/收卷等演示能力，但不能发言（避免冒充老师发公告）
        if session.student_id in self.extra_teacher_ids:
            raise ProtocolError(E_ROLE_FORBIDDEN, "演示观测台不能发言")
        scope = msg["scope"]
        to = str(msg.get("to") or "")
        text = str(msg["text"]).strip()
        if not text:
            raise ProtocolError(E_BAD_REQUEST, "消息不能为空")
        # G2：校验层按协议常量 500 兜底，配置调小后必须在这里再判一次，
        # 否则 `chat.max_chars=10` 只影响 WELCOME 通知，第三方客户端仍能发长消息。
        if len(text) > chat.max_chars:
            raise ProtocolError(
                E_BAD_REQUEST, f"消息长度不能超过 {chat.max_chars} 字"
            )

        # 学生私聊只能发给老师（to 留空表示「本房间老师」），不允许指定同学。
        if session.role == messages.ROLE_STUDENT and scope == messages.CHAT_SCOPE_PRIVATE and to:
            raise ProtocolError(E_ROLE_FORBIDDEN, "学生只能把私聊发给老师")

        live = ctx.room.live_question() is not None
        chat.ensure_can_send(
            role=session.role, student_id=session.student_id, scope=scope, live=live
        )

        target = None
        if scope == messages.CHAT_SCOPE_PRIVATE and session.role == messages.ROLE_TEACHER:
            target = ctx.registry.get(to)
            if target is None or target.role != messages.ROLE_STUDENT:
                raise ProtocolError(E_BAD_REQUEST, "目标学生不在本房间")
            if target.conn_state == CONN_DEAD:
                raise ProtocolError(E_CHAT_TARGET_OFFLINE)

        # N3：学生私聊老师时，先确认「有真正在线的老师」再落库/回显，否则静默丢失。
        # 观测者（extra_teacher_ids）不接收学生私聊，不能算作收件人。
        teacher_recipients: list = []
        if scope == messages.CHAT_SCOPE_PRIVATE and session.role == messages.ROLE_STUDENT:
            teacher_recipients = [
                teacher
                for teacher in ctx.registry.by_role(messages.ROLE_TEACHER)
                if teacher.conn_state != CONN_DEAD
                and teacher.student_id not in self.extra_teacher_ids
            ]
            if not teacher_recipients:
                raise ProtocolError(E_CHAT_TARGET_OFFLINE, "老师当前不在线，消息未送达")

        # @ 只认本房间真实存在的学号；"@all" 原样保留，非法 ID 静默丢弃（避免高亮幽灵用户）
        mentions: list[str] = []
        for item in msg.get("mentions") or []:
            if item == messages.CHAT_MENTION_ALL or ctx.registry.get(item) is not None:
                mentions.append(item)

        anonymous = bool(
            msg.get("anonymous")
            and session.role == messages.ROLE_STUDENT
            and scope == messages.CHAT_SCOPE_ROOM
        )
        payload = chat.append(
            scope=scope,
            sender_id=session.student_id,
            sender_name=session.display_name(),
            sender_role=session.role,
            to=to,
            text=text,
            mentions=mentions,
            anonymous=anonymous,
            ts=messages.now_ts(),
        )
        if scope == messages.CHAT_SCOPE_ROOM:
            # 带上 client_msg_id 一起广播：只有发送者会命中本地 pending，
            # 其他客户端按 seq 去重时忽略该字段（值为随机串，不泄露信息）。
            frame = messages.make(
                messages.CHAT_MESSAGE,
                ctx.room_id,
                client_msg_id=msg["client_msg_id"],
                **payload,
            )
            if anonymous:
                self._broadcast(
                    messages.make(
                        messages.CHAT_MESSAGE,
                        ctx.room_id,
                        client_msg_id=msg["client_msg_id"],
                        **dict(payload, sender_id="", sender_name="匿名同学"),
                    ),
                    ctx,
                    role=messages.ROLE_STUDENT,
                )
                self._broadcast(frame, ctx, role=messages.ROLE_TEACHER)
            else:
                self._broadcast(frame, ctx)
            return

        frame = messages.make(messages.CHAT_MESSAGE, ctx.room_id, **payload)
        if session.role == messages.ROLE_STUDENT:
            # 私聊：只投给本房间的在线教师（不含观测者），绝不进入全班广播路径
            delivered = 0
            for teacher in teacher_recipients:
                if teacher.conn.send(frame):
                    delivered += 1
            if not delivered:
                # 目标是「在线教师集合」，理论上已在落库前拦住；这里是「检查通过但 send
                # 全部失败」的窄竞态兜底：连接刚断 / 写缓冲溢出。
                # 回 1015 前必须回滚刚写的那条，否则「未送达 → 不落库」就不成立。
                chat.discard(payload["seq"])
                raise ProtocolError(E_CHAT_TARGET_OFFLINE, "老师当前不在线，消息未送达")
        else:
            # `send()` 返回 False 说明连接不可用或写缓冲溢出：必须回 1015，不能假装送达。
            # 同样要回滚落库——「未送达 → 不落库」对教师下行方向一样成立。
            if not target.conn.send(frame):
                chat.discard(payload["seq"])
                raise ProtocolError(E_CHAT_TARGET_OFFLINE)

        # 发送者回显：带 client_msg_id，客户端据此把「发送中」替换成「已送达」
        session.conn.send(
            messages.make(
                messages.CHAT_MESSAGE,
                ctx.room_id,
                client_msg_id=msg["client_msg_id"],
                **payload,
            )
        )

    def _on_chat_mute(self, msg: dict, session) -> None:
        if session.role != messages.ROLE_TEACHER:
            raise ProtocolError(E_ROLE_FORBIDDEN, "只有教师可以禁言")
        if session.student_id in self.extra_teacher_ids:
            raise ProtocolError(E_ROLE_FORBIDDEN, "演示观测台不能禁言")
        ctx = self._ctx_for_msg(msg)
        chat = self._chat_of(ctx)
        scope = msg["scope"]
        student_id = str(msg.get("student_id") or "")
        if scope == "student":
            target = ctx.registry.get(student_id)
            if target is None or target.role != messages.ROLE_STUDENT:
                raise ProtocolError(E_BAD_REQUEST, "目标学生不在本房间")
        chat.set_mute(scope, student_id, bool(msg["muted"]))
        self._push_chat_state(ctx)
        log.info(
            "CHAT_MUTE room=%s scope=%s student=%s muted=%s",
            ctx.room_id,
            scope,
            student_id or "-",
            bool(msg["muted"]),
        )

    def _on_chat_history(self, msg: dict, session) -> None:
        ctx = self._ctx_for_msg(msg)
        chat = self._chat_of(ctx)
        scope = msg["scope"]
        peer_id = str(msg.get("peer_id") or "")
        if scope == messages.CHAT_SCOPE_PRIVATE and session.student_id in self.extra_teacher_ids:
            # N2：观测台不能通过「拉历史」绕过「不收私聊」，否则隐私仍然泄露
            raise ProtocolError(E_ROLE_FORBIDDEN, "演示观测台不能查看私聊记录")
        if scope == messages.CHAT_SCOPE_PRIVATE:
            if session.role == messages.ROLE_STUDENT:
                # 学生只能拉自己的私聊线程，忽略客户端传的 peer_id
                peer_id = session.student_id
            elif not peer_id:
                raise ProtocolError(E_BAD_REQUEST, "教师拉取私聊历史必须指定 peer_id")
        limit = int(msg.get("limit") or 50)
        # v1.25：多取一条来判断 has_more。此前用 len(items) >= limit，恰好等于上限时
        # 会误报「还有更多」，客户端会一直往下翻却翻不到新内容。
        want = min(limit + 1, MAX_HISTORY_LIMIT)
        items = chat.history(
            scope=scope,
            peer_id=peer_id,
            limit=want,
            before_seq=int(msg.get("before_seq") or 0),
        )
        has_more = len(items) > limit
        items = items[:limit]
        session.conn.send(
            messages.make(
                messages.CHAT_HISTORY_RESULT,
                ctx.room_id,
                scope=scope,
                peer_id=peer_id,
                messages=[
                    self._chat_item_payload(item, viewer_role=session.role) for item in items
                ],
                has_more=has_more,
            )
        )

    def _chat_state_for(self, ctx: RoomContext, session) -> dict:
        """按接收者角色裁剪 `CHAT_STATE`：教师看名单，学生只知道自己的状态。"""
        chat = ctx.chat
        state = chat.state()
        payload = {
            "mute_all": state["mute_all"],
            "locked": ctx.room.live_question() is not None,
            "max_chars": chat.max_chars,
            "can_broadcast": chat.student_can_broadcast,
        }
        if session.role == messages.ROLE_TEACHER:
            payload["muted_ids"] = sorted(state["muted_ids"])
        else:
            payload["muted"] = chat.is_muted(session.student_id)
        return payload

    def _push_chat_state(self, ctx: RoomContext) -> None:
        """禁言/答题锁定变化后同步状态。

        教师帧带完整 `muted_ids`；学生帧只带「自己是否被禁言」，不把禁言名单暴露给全班。
        """
        chat = ctx.chat
        if chat is None:
            return
        for teacher in ctx.registry.by_role(messages.ROLE_TEACHER):
            if teacher.conn_state == CONN_DEAD:
                continue
            teacher.conn.send(
                messages.make(
                    messages.CHAT_STATE, ctx.room_id, **self._chat_state_for(ctx, teacher)
                )
            )
        for student in ctx.registry.students():
            if student.conn_state == CONN_DEAD:
                continue
            student.conn.send(
                messages.make(
                    messages.CHAT_STATE, ctx.room_id, **self._chat_state_for(ctx, student)
                )
            )

    def _finish_question(self, ctx: RoomContext, question, reason: str) -> None:
        # 锁外落库 + 批量回填判分：close_question 已释放房间锁，此时已无合法提交
        self._persist_question_state(ctx, question)
        self._persist_room_state(ctx)
        self._backfill_judgments(ctx, question)

        # fill 没有选项票数，final_counts 改带「归一化答案 → 次数」（供 Top3 展示）
        counts = ctx.stats.counts(question.qid)
        final_counts = counts if counts else ctx.stats.freq(question.qid)
        # reason 只写日志、不随 Q_CLOSED 广播：协议字段零变更（见 docs/protocol.md Q_CLOSED 注）
        self._broadcast(self._q_closed_payload(ctx, question), ctx)
        log.info(
            "Q_CLOSED qid=%s room=%s reason=%s final_counts=%s correct=%s correct_count=%d",
            question.qid,
            ctx.room_id,
            reason,
            final_counts,
            question.correct,
            ctx.stats.correct_count(question.qid),
        )
        self.store.log_event(
            ctx.room_id,
            "q_close",
            qid=question.qid,
            detail={
                "reason": reason,
                "submitted": ctx.stats.submitted_count(question.qid),
                "correct_count": ctx.stats.correct_count(question.qid),
            },
        )
        self._broadcast_stats(ctx, question.qid)
        # v1.23：整批题都收完才解锁频道，避免批量发题时反复推送状态
        if not ctx.room.live_questions():
            self._push_chat_state(ctx)

    def _backfill_judgments(self, ctx: RoomContext, question) -> None:
        """收卷后按 DB 全量重判并回填 `is_correct` / `score`（幂等；含旧库未判分的历史行）。"""
        try:
            rows = self.store.list_submissions(ctx.room_id, question.qid)
            judgments = []
            for student_id, answer in rows:
                score = ctx.room.judge_score(question.qid, answer)
                judgments.append((student_id, 1 if score >= 1.0 - 1e-9 else 0, score))
            self.store.backfill_judgments(ctx.room_id, question.qid, judgments)
            # 内存判对数/得分总和与 DB 回填对齐：恢复「过期 LIVE」时 restore() 曾把 NULL 按 0 计入
            ctx.stats.refresh_judgments(
                question.qid,
                sum(flag for _, flag, _ in judgments),
                sum(score for _, _, score in judgments),
            )
            log.info(
                "BACKFILL room=%s qid=%s rows=%d db_sum=%d mem=%d avg_score=%.3f",
                ctx.room_id,
                question.qid,
                len(judgments),
                self.store.correct_sum(ctx.room_id, question.qid),
                ctx.stats.correct_count(question.qid),
                ctx.stats.snapshot(question.qid)["avg_score"],
            )
        except Exception:
            log.warning("判分回填失败 room=%s qid=%s", ctx.room_id, question.qid, exc_info=True)

    # ------------------------------------------------------------------ broadcast
    def _q_started_payload(self, ctx: RoomContext, question) -> dict:
        return messages.make(
            messages.Q_STARTED,
            ctx.room_id,
            qid=question.qid,
            qtype=question.qtype,
            stem=question.stem,
            options=list(question.options),
            deadline_ts=question.deadline_ts,
            server_ts=messages.now_ts(),
        )

    def _q_closed_payload(self, ctx: RoomContext, question) -> dict:
        """收卷结果统一载荷：广播与迟入学生补发共用，避免两处字段漂移。"""
        counts = ctx.stats.counts(question.qid)
        return messages.make(
            messages.Q_CLOSED,
            ctx.room_id,
            qid=question.qid,
            final_counts=counts if counts else ctx.stats.freq(question.qid),
            correct=question.correct,
            # v1.14：多选部分给分的平均分；旧客户端忽略未知字段
            avg_score=ctx.stats.snapshot(question.qid)["avg_score"],
        )

    def _broadcast(self, msg: dict, ctx: RoomContext, role: str | None = None) -> None:
        if role is None:
            sessions = ctx.registry.students() + ctx.registry.by_role(messages.ROLE_TEACHER)
        else:
            sessions = ctx.registry.by_role(role)
        for session in sessions:
            if session.conn_state == CONN_DEAD:
                continue
            try:
                session.conn.send(msg)
            except Exception:
                log.exception("广播失败 room=%s student_id=%s", ctx.room_id, session.student_id)

    @staticmethod
    def _teacher_online(ctx: RoomContext) -> bool:
        """本房间是否还有在线的教师（DEAD 会话不算在线）。"""
        return any(
            session.conn_state != CONN_DEAD
            for session in ctx.registry.by_role(messages.ROLE_TEACHER)
        )

    def _broadcast_presence(self, ctx: RoomContext) -> None:
        """v1.19：把「老师是否在线」推给房间里的学生。

        复用 STATS 外壳（qid="" 的全局统计帧），学生端只读 `teacher_online` / `online`，
        不新增消息类型：旧客户端会忽略这个分支，旧服务端不推也不会破坏新客户端。
        """
        self._broadcast(
            messages.make(
                messages.STATS,
                ctx.room_id,
                qid="",
                counts={},
                total=0,
                submitted=0,
                online=ctx.registry.online_count(),
                teacher_online=self._teacher_online(ctx),
            ),
            ctx,
            role=messages.ROLE_STUDENT,
        )

    def _broadcast_stats(
        self, ctx_or_room: "RoomContext | str", force_qid: str = "", *, coalesce: bool = False
    ) -> None:
        """推送本房间教师端 STATS。

        默认立即推送（控制面事件：发题/收卷/上下线，测试与界面都依赖同步可见）。
        `coalesce=True` 用于提交风暴：窗口内合并，尾帧由 `_stats_flush_loop` 补发，
        把 O(N²) 次推送压成「每窗口每题型一次」。
        """
        room_id = ctx_or_room.room_id if isinstance(ctx_or_room, RoomContext) else str(ctx_or_room)
        ctx = self.rooms.get(room_id)
        if ctx is None:
            return
        live_qids = [question.qid for question in ctx.room.live_questions()]
        if force_qid and (force_qid in live_qids or not live_qids):
            # G15：一次提交只影响该题，批量发题时不再把整批题各推一遍
            # （否则单条提交会做 O(批大小) 次明细查询与全量聚合）。
            qids = [force_qid]
        elif live_qids:
            qids = live_qids
        else:
            qids = [ctx.room.snapshot()["qid"] or ctx.last_qid]

        if not coalesce:
            for qid in qids:
                self._send_stats_now(room_id, qid)
            return

        now = time.monotonic()
        for qid in qids:
            key = (room_id, qid)
            if now - self._stats_last_sent.get(key, 0.0) >= self.stats_min_interval_s:
                self._send_stats_now(room_id, qid)
            else:
                with self._stats_lock:
                    self._stats_dirty.add(key)

    def _send_stats_now(self, room_id: str, qid: str) -> None:
        key = (room_id, qid)
        with self._stats_lock:
            self._stats_dirty.discard(key)
            self._stats_last_sent[key] = time.monotonic()
        self._send_stats(room_id, qid)

    def _stats_flush_loop(self) -> None:
        """窗口到期后补发被合并掉的尾帧，保证教师端最终看到最新计数。"""
        while not self._stats_stop.is_set():
            with self._stats_lock:
                dirty = list(self._stats_dirty)
            if not dirty:
                self._stats_stop.wait(0.05)
                continue
            now = time.monotonic()
            due = [
                key
                for key in dirty
                if now - self._stats_last_sent.get(key, 0.0) >= self.stats_min_interval_s
            ]
            if not due:
                self._stats_stop.wait(0.02)
                continue
            for room_id, qid in due:
                try:
                    self._send_stats_now(room_id, qid)
                except Exception:
                    log.exception("STATS 合并补发失败 room=%s qid=%s", room_id, qid)
                    with self._stats_lock:
                        self._stats_dirty.discard((room_id, qid))

    def _drop_stats_keys(self, room_id: str) -> None:
        """房间被删除/归档后清掉该房间的 STATS 缓存键，避免字典随建房/删房无限增长。"""
        with self._stats_lock:
            self._stats_dirty = {key for key in self._stats_dirty if key[0] != room_id}
            for key in [key for key in self._stats_last_sent if key[0] == room_id]:
                self._stats_last_sent.pop(key, None)

    def _send_stats(self, room_id: str, qid: str) -> None:
        ctx = self.rooms.get(room_id)
        if ctx is None:
            return
        # 没有在线教师时不做明细查询与序列化（提交风暴下这是最贵的一段）。
        if not any(
            session.conn_state != CONN_DEAD
            for session in ctx.registry.by_role(messages.ROLE_TEACHER)
        ):
            return
        # `last_qid` 可能指向 config 已删除的孤儿题，用遍历取题避免 get() 抛 1006
        question = next((item for item in ctx.room.all_questions() if item.qid == qid), None)
        qtype = question.qtype if question is not None else ""
        if qid and question is not None:
            data = ctx.stats.snapshot(qid)
            details = self._submission_details(ctx.room_id, qid)
            if details is None:
                # B3：读取失败不能伪装成「0 人提交」，必须给教师可执行告警
                self._alert_read_failure(ctx, "submission_details", qid)
                details = []
        elif qid:
            # v1.23：qid 指向已不存在的题（config 删题/历史 last_qid）。以前会走
            # stats.snapshot → option_keys(未知 qid) 硬造 A~D 四个 0 票桶，还会给幽灵
            # qid 建计数条目；这里直接给空快照，避免伪造数据。
            data = {"counts": {}, "total": 0, "submitted": 0, "correct_count": 0, "avg_score": 0.0}
            details = []
        else:
            data = {
                "counts": {key: 0 for key in ctx.room.option_keys()},
                "total": 0,
                "submitted": 0,
                "correct_count": 0,
                "avg_score": 0.0,
            }
            details = []
        fields = {
            "qid": qid,
            "counts": data["counts"],
            "total": data["total"],
            "submitted": data["submitted"],
            "online": ctx.registry.online_count(),
            "correct_count": data.get("correct_count", 0),
            "avg_score": data.get("avg_score", 0.0),
        }
        # 教师端点击「在线学生 / 已提交」卡片时展示名单；STATS 本就只发给教师
        fields["online_students"] = sorted(
            (
                {
                    "student_id": session.student_id,
                    "nickname": session.nickname or session.student_id,
                }
                for session in ctx.registry.students()
                if session.conn_state != CONN_DEAD
            ),
            key=lambda item: item["student_id"],
        )
        seen_students: set[str] = set()
        submitted_students = []
        for row in details:
            sid = str(row["student_id"])
            if sid in seen_students:
                continue
            seen_students.add(sid)
            submitted_students.append(
                {"student_id": sid, "nickname": str(row["nickname"] or sid)}
            )
        fields["submitted_students"] = submitted_students
        if qtype:
            fields["qtype"] = qtype
        if qid:
            # 只发给教师（本方法 role=teacher）：学生端不会收到其他同学的答案与昵称
            fields["answer_students"] = self._answer_students(details, qtype)
            if qtype == messages.Q_FILL:
                fields["wrong_answers"] = [
                    {
                        "student_id": row["student_id"],
                        "nickname": row["nickname"],
                        "answer": row["answer"],
                    }
                    for row in details
                    if row["is_correct"] == 0
                ][:20]
        self._broadcast(
            messages.make(messages.STATS, ctx.room_id, **fields),
            ctx,
            role=messages.ROLE_TEACHER,
        )

    def _submission_details(self, room_id: str, qid: str) -> list[dict] | None:
        """读取某题提交明细；失败返回 None（区别于「确实没有提交」的空列表）。"""
        try:
            return self.store.submission_details(room_id, qid)
        except Exception:
            log.warning("读取提交明细失败 room=%s qid=%s", room_id, qid, exc_info=True)
            return None

    @staticmethod
    def _answer_students(details: list[dict], qtype: str) -> dict[str, list[dict]]:
        """按答案聚合学生：单选/多选键为选项字母，填空键为归一化文本（与 freq 一致）。"""
        mapping: dict[str, list[dict]] = {}
        for row in details:
            answer = row["answer"]
            if qtype == messages.Q_FILL:
                if not isinstance(answer, str):
                    continue
                keys = [normalize_text(answer)]
            elif isinstance(answer, list):
                keys = [str(part) for part in answer]
            else:
                keys = [str(answer)]
            for key in keys:
                mapping.setdefault(key, []).append(
                    {"student_id": row["student_id"], "nickname": row["nickname"]}
                )
        return mapping

    # ------------------------------------------------------------------ heartbeat
    def _heartbeat_loop(self) -> None:
        while self._running:
            # 单轮异常不能让扫描线程永久退出：否则 SUSPECT/DEAD 再也不推进，
            # 死连接和会话会一直被算作在线。
            try:
                self._heartbeat_scan_once()
            except Exception:  # noqa: BLE001 - 心跳线程必须自愈
                log.exception("心跳扫描异常，已跳过本轮")
            time.sleep(max(0.2, self.scan_interval_s))

    def _heartbeat_scan_once(self) -> None:
        for ctx in list(self.rooms.values()):
            suspects, dead, expired = ctx.registry.scan()
            for session in suspects:
                log.info(
                    "SUSPECT room=%s student_id=%s idle>=%ss",
                    ctx.room_id,
                    session.student_id,
                    ctx.registry.suspect_after_s,
                )
            for session in dead:
                log.warning(
                    "DEAD room=%s student_id=%s idle>=%ss, closing（会话保留 %ss 供重连认领）",
                    ctx.room_id,
                    session.student_id,
                    ctx.registry.dead_after_s,
                    ctx.registry.dead_after_s,
                )
                session.conn.close()
            for session in expired:
                log.info(
                    "PURGE room=%s student_id=%s 保留期结束，会话已移除",
                    ctx.room_id,
                    session.student_id,
                )
            if dead:
                self._broadcast_stats(ctx)
                if any(session.role == messages.ROLE_TEACHER for session in dead):
                    # 教师心跳超时被判 DEAD：学生端同样要看到「当前老师不在线」
                    self._broadcast_presence(ctx)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ClassLive 课堂实时答题服务端")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG), help="配置文件路径")
    parser.add_argument(
        "--insecure",
        action="store_true",
        help="显式允许在非回环地址且未配置 teacher.token 时启动（不推荐）",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    _set_console_title("ClassLive Server")

    try:
        config = load_config(args.config)
        server = ClassLiveServer(config, allow_insecure_teacher=args.insecure)
    except (ValueError, KeyError) as exc:
        log.error("配置有问题，服务端未启动：%s", exc)
        return 1
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("收到 Ctrl+C，准备退出")
    except (OSError, OverflowError):
        return 1
    finally:
        server.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
