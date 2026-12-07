"""消息构造与字段校验：多房间消息契约（与 docs/protocol.md v1.13 一致）。"""

from __future__ import annotations

import re
import time
import uuid

from .errors import E_BAD_REQUEST, ProtocolError

# 客户端 -> 服务端
JOIN = "JOIN"
SUBMIT = "SUBMIT"
RESYNC = "RESYNC"
PING = "PING"
Q_START = "Q_START"
Q_BATCH = "Q_BATCH"
Q_CLOSE = "Q_CLOSE"
Q_DEFINE = "Q_DEFINE"
Q_DELETE = "Q_DELETE"
ROOM_NEW = "ROOM_NEW"
# v1.13 房间管理（仅教师）
ROOM_LIST = "ROOM_LIST"
ROOM_CREATE = "ROOM_CREATE"
ROOM_CLOSE = "ROOM_CLOSE"

# v1.23 聊天：`scope=room` 为课堂频道，`scope=private` 为师生一对一
CHAT_SEND = "CHAT_SEND"
CHAT_MUTE = "CHAT_MUTE"
CHAT_HISTORY = "CHAT_HISTORY"

# 服务端 -> 客户端
WELCOME = "WELCOME"
Q_STARTED = "Q_STARTED"
BATCH_STARTED = "BATCH_STARTED"
Q_DEFINED = "Q_DEFINED"
Q_REMOVED = "Q_REMOVED"
SUBMIT_ACK = "SUBMIT_ACK"
SUBMIT_DUP = "SUBMIT_DUP"
STATS = "STATS"
Q_CLOSED = "Q_CLOSED"
RESYNC_STATE = "RESYNC_STATE"
ROOM_RESET = "ROOM_RESET"
PONG = "PONG"
ERROR = "ERROR"
# v1.13 房间管理回包
ROOM_LIST_RESULT = "ROOM_LIST_RESULT"
ROOM_CREATED = "ROOM_CREATED"
ROOM_CLOSED = "ROOM_CLOSED"
# v1.23 聊天回包
CHAT_MESSAGE = "CHAT_MESSAGE"
CHAT_STATE = "CHAT_STATE"
CHAT_HISTORY_RESULT = "CHAT_HISTORY_RESULT"

CLIENT_TO_SERVER = frozenset(
    {
        JOIN,
        SUBMIT,
        RESYNC,
        PING,
        Q_START,
        Q_BATCH,
        Q_CLOSE,
        Q_DEFINE,
        Q_DELETE,
        ROOM_NEW,
        ROOM_LIST,
        ROOM_CREATE,
        ROOM_CLOSE,
        CHAT_SEND,
        CHAT_MUTE,
        CHAT_HISTORY,
    }
)
SERVER_TO_CLIENT = frozenset(
    {
        WELCOME,
        Q_STARTED,
        BATCH_STARTED,
        Q_DEFINED,
        Q_REMOVED,
        SUBMIT_ACK,
        SUBMIT_DUP,
        STATS,
        Q_CLOSED,
        RESYNC_STATE,
        ROOM_RESET,
        PONG,
        ERROR,
        ROOM_LIST_RESULT,
        ROOM_CREATED,
        ROOM_CLOSED,
        CHAT_MESSAGE,
        CHAT_STATE,
        CHAT_HISTORY_RESULT,
    }
)
ALL_TYPES = CLIENT_TO_SERVER | SERVER_TO_CLIENT

ROLE_STUDENT = "student"
ROLE_TEACHER = "teacher"
VALID_ROLES = frozenset({ROLE_STUDENT, ROLE_TEACHER})

# R8 题型枚举：缺省即 single（旧客户端与服务端配置不受影响）
Q_SINGLE = "single"
Q_MULTI = "multi"
Q_FILL = "fill"
VALID_QTYPES = frozenset({Q_SINGLE, Q_MULTI, Q_FILL})

# v1.23 聊天作用域与限制：room=课堂频道（受禁言/答题锁定），private=师生一对一
CHAT_SCOPE_ROOM = "room"
CHAT_SCOPE_PRIVATE = "private"
VALID_CHAT_SCOPES = frozenset({CHAT_SCOPE_ROOM, CHAT_SCOPE_PRIVATE})
# 服务端与客户端同口径：单条正文上限（字符数，按 Python len 计）
CHAT_MAX_CHARS = 500
CHAT_MAX_MENTIONS = 32
CHAT_MENTION_ALL = "@all"
# 禁言控制的作用域：all=全员，student=单个学生
VALID_CHAT_MUTE_SCOPES = frozenset({"all", "student"})


def now_ts() -> int:
    """当前 UTC 毫秒时间戳（仅用于日志与展示）。"""
    return int(time.time() * 1000)


def make(msg_type: str, room_id: str, **fields) -> dict:
    """构造一条带通用字段的消息（msg_id 由调用方本地生成）。"""
    if msg_type not in ALL_TYPES:
        raise ProtocolError(E_BAD_REQUEST, f"未知消息类型 {msg_type!r}")
    msg = {
        "msg_id": uuid.uuid4().hex,
        "type": msg_type,
        "ts": now_ts(),
        "room_id": room_id,
    }
    msg.update(fields)
    return msg


def make_error(code: int, msg: str, room_id: str, ref_msg_id: str = "") -> dict:
    return make(ERROR, room_id, code=code, msg=msg, ref_msg_id=ref_msg_id)


def _need_str(msg: dict, field: str) -> str:
    value = msg.get(field)
    if not isinstance(value, str) or not value:
        raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 必须是非空字符串")
    return value


def _need_plain_str(msg: dict, field: str, allow_empty: bool = False) -> str:
    value = msg.get(field)
    if not isinstance(value, str) or (not allow_empty and not value):
        raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 必须是字符串")
    return value


def _need_int(msg: dict, field: str) -> int:
    value = msg.get(field)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 必须是整数")
    return value


def _need_bool(msg: dict, field: str) -> bool:
    value = msg.get(field)
    if not isinstance(value, bool):
        raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 必须是布尔值")
    return value


def _need_score(msg: dict, field: str) -> float:
    """0~1 的浮点得分字段（avg_score / score）；bool 不算数字。"""
    value = msg.get(field)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 必须是 0~1 的数字")
    if not 0.0 <= float(value) <= 1.0:
        raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 必须在 0~1 之间")
    return float(value)


def _need_dict(msg: dict, field: str) -> dict:
    value = msg.get(field)
    if not isinstance(value, dict):
        raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 必须是对象")
    return value


def _need_str_list(msg: dict, field: str) -> list[str]:
    value = msg.get(field)
    if not isinstance(value, list) or not all(isinstance(x, str) for x in value):
        raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 必须是字符串数组")
    return value


def _need_int_or_none(msg: dict, field: str) -> int | None:
    value = msg.get(field)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 必须是整数或 null")
    return value


def _need_str_or_str_list(msg: dict, field: str) -> str | list[str]:
    """R8：`answer` 接受 str 或 list[str]；只做**形状**（类型），语义一律交给 room（1007）。

    - str：只校验类型，**不校验长度**。填空的空串、41 字必须由 `room.validate_answer` 回 1007。
    - list[str]：只要求每个元素是 `str`；空列表、超过 4 项、空串元素、重复键同样放行，
      长度 1~4 由语义层判 1007。若在此拦成长度错误，会与填空超长（1007）口径不一致。
    """
    value = msg.get(field)
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        for item in value:
            if not isinstance(item, str):
                raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 的元素必须是字符串")
        return value
    raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 必须是字符串或字符串数组")


def _need_dict_or_none(msg: dict, field: str) -> dict | None:
    value = msg.get(field)
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 必须是对象或 null")
    return value


def _need_str_max(msg: dict, field: str, max_chars: int) -> str:
    """字符串字段 + 长度上限：JOIN 的标识类字段会入库/写日志，必须有界。"""
    value = _need_str(msg, field)
    if len(value) > max_chars:
        raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 长度不能超过 {max_chars}")
    return value


def _validate_join(msg: dict) -> None:
    # O2：student_id / nickname 过去只校验非空，超长值会原样入库并写日志。
    _need_str_max(msg, "student_id", 64)
    _need_str_max(msg, "nickname", 64)
    role = _need_str(msg, "role")
    if role not in VALID_ROLES:
        raise ProtocolError(E_BAD_REQUEST, "role 必须是 student 或 teacher")
    _need_str(msg, "client_ver")
    _need_str_max(msg, "token", 128)
    # v1.24：可选课堂口令（config.student.code 非空时服务端会校验）；缺省不要求。
    if msg.get("code") is not None:
        _need_str_max(msg, "code", 128)


def _validate_submit(msg: dict) -> None:
    _need_str(msg, "qid")
    _need_str_or_str_list(msg, "answer")
    # O1：nonce 仅用于客户端重试相关性追踪；服务端幂等由数据库
    # UNIQUE(room_id, qid, student_id) 保证，nonce 不参与去重判定。
    _need_str(msg, "nonce")
    _need_int(msg, "local_ts")


def _validate_resync(msg: dict) -> None:
    _need_plain_str(msg, "qid", allow_empty=True)


def _validate_qid_only(msg: dict) -> None:
    _need_str(msg, "qid")


def _validate_q_start(msg: dict) -> None:
    _need_str(msg, "qid")
    # 本次发题的时长覆盖（秒）；缺省沿用题目配置
    if msg.get("duration_s") is not None:
        duration_s = _need_int(msg, "duration_s")
        if not 1 <= duration_s <= 3600:
            raise ProtocolError(E_BAD_REQUEST, "duration_s 必须是 1~3600 秒")


def _validate_q_batch(msg: dict) -> None:
    """批量发题：一次下发多道题，共用一个总时长（学生按顺序作答）。"""
    qids = _need_str_list(msg, "qids")
    if not 1 <= len(qids) <= 20:
        raise ProtocolError(E_BAD_REQUEST, "qids 必须是 1~20 道题")
    if len(set(qids)) != len(qids):
        raise ProtocolError(E_BAD_REQUEST, "qids 不能重复")
    duration_s = _need_int(msg, "duration_s")
    if not 1 <= duration_s <= 3600:
        raise ProtocolError(E_BAD_REQUEST, "duration_s 必须是 1~3600 秒")
    # 可选：本批是否按学生随机题序（缺省沿用 config.room.shuffle_questions）
    if msg.get("shuffle") is not None:
        _need_bool(msg, "shuffle")


def _validate_batch_started(msg: dict) -> None:
    _need_str_list(msg, "qids")
    _validate_question_defs(msg.get("questions") or [], "questions")
    _need_int(msg, "deadline_ts")
    _need_int(msg, "server_ts")
    if msg.get("submitted_qids") is not None:
        _need_str_list(msg, "submitted_qids")


def _validate_question_defs(value, field: str = "custom_questions") -> None:
    """WELCOME/Q_DEFINED 共用的题面结构校验（内容合法性仍由 room 判定）。"""
    if not isinstance(value, list):
        raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 必须是数组")
    for item in value:
        if not isinstance(item, dict):
            raise ProtocolError(E_BAD_REQUEST, f"字段 {field} 的元素必须是对象")
        _need_str(item, "qid")
        _need_str(item, "stem")
        qtype = item.get("qtype")
        if qtype is not None and qtype not in VALID_QTYPES:
            raise ProtocolError(E_BAD_REQUEST, f"字段 {field}.qtype 非法")
        if item.get("options") is not None:
            _need_str_list(item, "options")
        if item.get("accept") is not None:
            _need_str_list(item, "accept")
        if item.get("correct") is not None:
            _need_plain_str(item, "correct", allow_empty=True)
        if item.get("duration_s") is not None:
            _need_int(item, "duration_s")
        state = item.get("state")
        if state is not None and state not in ("DRAFT", "LIVE", "CLOSED"):
            raise ProtocolError(E_BAD_REQUEST, f"字段 {field}.state 非法")


def _validate_welcome(msg: dict) -> None:
    _need_str(msg, "session_id")
    _need_int(msg, "server_ts")
    _need_int(msg, "heartbeat_s")
    _need_str(msg, "room_state")
    # 教师端据此询问「延续上次课堂 / 新建课堂」；旧服务端不带这两个字段也合法。
    if msg.get("restored") is not None:
        _need_bool(msg, "restored")
    if msg.get("last_qid") is not None:
        _need_plain_str(msg, "last_qid", allow_empty=True)
    # 仅教师端：本房间已上传的自定义题目，用于重启后重建题目按钮
    if msg.get("custom_questions") is not None:
        _validate_question_defs(msg["custom_questions"])
    # 仅教师端：本房间全量题目快照（含被编辑的内置题），客户端据此整体校准题目条
    if msg.get("questions") is not None:
        _validate_question_defs(msg["questions"], "questions")
    # v1.19：学生端据此判断「当前老师是否在线」；旧服务端不带该字段时按在线处理
    if msg.get("teacher_online") is not None:
        _need_bool(msg, "teacher_online")


def _validate_q_define(msg: dict) -> None:
    """教师上传/修改题目：qid 缺省时由服务端分配，携带 qid 表示修改该题。"""
    if msg.get("qid") is not None:
        _need_str(msg, "qid")
    qtype = _need_str(msg, "qtype")
    if qtype not in VALID_QTYPES:
        raise ProtocolError(E_BAD_REQUEST, f"qtype 必须是 {sorted(VALID_QTYPES)} 之一")
    _need_str_max(msg, "stem", 300)
    _need_str_list(msg, "options")
    _need_str(msg, "correct")
    if msg.get("accept") is not None:
        _need_str_list(msg, "accept")
    duration_s = _need_int(msg, "duration_s")
    if duration_s <= 0:
        raise ProtocolError(E_BAD_REQUEST, "duration_s 必须是正整数")


def _validate_q_defined(msg: dict) -> None:
    _validate_question_defs([msg], "Q_DEFINED")


def _validate_q_started(msg: dict) -> None:
    _need_str(msg, "qid")
    _need_str(msg, "stem")
    _need_str_list(msg, "options")
    _need_int(msg, "deadline_ts")
    _need_int(msg, "server_ts")
    qtype = msg.get("qtype")
    if qtype is not None and qtype not in VALID_QTYPES:
        raise ProtocolError(E_BAD_REQUEST, f"qtype 必须是 {sorted(VALID_QTYPES)} 之一")


def _validate_submit_ack(msg: dict) -> None:
    _need_str(msg, "qid")
    _need_bool(msg, "accepted")
    _need_int(msg, "server_seq")


def _validate_submit_dup(msg: dict) -> None:
    _need_str(msg, "qid")
    _need_int(msg, "first_submit_ts")


def _validate_stats(msg: dict) -> None:
    _need_plain_str(msg, "qid", allow_empty=True)
    _need_dict(msg, "counts")
    _need_int(msg, "total")
    _need_int(msg, "submitted")
    _need_int(msg, "online")
    correct_count = msg.get("correct_count")
    if correct_count is not None:
        if isinstance(correct_count, bool) or not isinstance(correct_count, int):
            raise ProtocolError(E_BAD_REQUEST, "correct_count 必须是整数")
        if correct_count < 0:
            raise ProtocolError(E_BAD_REQUEST, "correct_count 不能为负")
    # v1.14：多选部分给分的平均分（0~1）；旧服务端不带该字段时客户端忽略
    if msg.get("avg_score") is not None:
        _need_score(msg, "avg_score")
    # 填空题专用：教师端据此隐藏 A~D 柱状/计数卡，并展示错答明细
    qtype = msg.get("qtype")
    if qtype is not None and qtype not in VALID_QTYPES:
        raise ProtocolError(E_BAD_REQUEST, f"qtype 必须是 {sorted(VALID_QTYPES)} 之一")
    wrong_answers = msg.get("wrong_answers")
    if wrong_answers is not None:
        if not isinstance(wrong_answers, list):
            raise ProtocolError(E_BAD_REQUEST, "wrong_answers 必须是数组")
        for item in wrong_answers:
            if not isinstance(item, dict):
                raise ProtocolError(E_BAD_REQUEST, "wrong_answers 的元素必须是对象")
            _need_str(item, "student_id")
            _need_plain_str(item, "nickname", allow_empty=True)
            _need_str(item, "answer")
    # 答案 → 学生列表（老师端点击选项/答案下钻用）；仅发给老师端
    answer_students = msg.get("answer_students")
    if answer_students is not None:
        if not isinstance(answer_students, dict):
            raise ProtocolError(E_BAD_REQUEST, "answer_students 必须是对象")
        for key, members in answer_students.items():
            if not isinstance(key, str):
                raise ProtocolError(E_BAD_REQUEST, "answer_students 的键必须是字符串")
            if not isinstance(members, list):
                raise ProtocolError(E_BAD_REQUEST, "answer_students 的值必须是数组")
            for member in members:
                if not isinstance(member, dict):
                    raise ProtocolError(E_BAD_REQUEST, "answer_students 的元素必须是对象")
                _need_str(member, "student_id")
                _need_plain_str(member, "nickname", allow_empty=True)
    # 在线/已提交名单（老师端点击卡片查看）；仅发给老师端
    for field in ("online_students", "submitted_students"):
        roster = msg.get(field)
        if roster is None:
            continue
        if not isinstance(roster, list):
            raise ProtocolError(E_BAD_REQUEST, f"{field} 必须是数组")
        for member in roster:
            if not isinstance(member, dict):
                raise ProtocolError(E_BAD_REQUEST, f"{field} 的元素必须是对象")
            _need_str(member, "student_id")
            _need_plain_str(member, "nickname", allow_empty=True)
    # v1.19：学生版 STATS 只带在线人数与「老师是否在线」，供学生端提示「当前老师不在线」
    if msg.get("teacher_online") is not None:
        _need_bool(msg, "teacher_online")


def _validate_q_closed(msg: dict) -> None:
    _need_str(msg, "qid")
    _need_dict(msg, "final_counts")
    _need_str(msg, "correct")
    if msg.get("avg_score") is not None:
        _need_score(msg, "avg_score")


def _validate_resync_state(msg: dict) -> None:
    _need_str(msg, "room_state")
    _need_plain_str(msg, "qid", allow_empty=True)
    _need_int_or_none(msg, "deadline_ts")
    _need_dict_or_none(msg, "my_submission")


def _validate_room_reset(msg: dict) -> None:
    _need_str(msg, "room_state")
    _need_plain_str(msg, "archived_room_id", allow_empty=True)
    # v1.17：新建课堂改为另开新房间，`next_room_id` 告知「老师去了哪个房间」；
    # 旧服务端不带该字段也合法（客户端按「无新房间」处理）。
    if msg.get("next_room_id") is not None:
        _need_plain_str(msg, "next_room_id", allow_empty=True)


# v1.13 房间标识：允许字母/数字/下划线/点/连字符，最长 64；
# 「@」保留给归档房间号（`<room_id>@archive-...`），运行时新建房间不得使用。
ROOM_ID_PATTERN = re.compile(r"[A-Za-z0-9_.-]{1,64}")


def valid_room_id(value: str) -> bool:
    return isinstance(value, str) and ROOM_ID_PATTERN.fullmatch(value) is not None


def _validate_room_list(msg: dict) -> None:
    return None


def _validate_room_create(msg: dict) -> None:
    room_id = _need_str_max(msg, "room_id", 64)
    if not ROOM_ID_PATTERN.fullmatch(room_id):
        raise ProtocolError(
            E_BAD_REQUEST, "room_id 只能包含字母、数字、下划线、点、连字符，长度 1~64"
        )
    if msg.get("title") is not None:
        _need_str_max(msg, "title", 64)
    # v1.19：服务器一间房都没有时，教师端还无法 JOIN，只能以「未加入的连接」建房：
    # 此时用可选 token 校验教师身份，并由客户端带上归属信息（owner_id/owner_name）。
    if msg.get("token") is not None:
        token = _need_plain_str(msg, "token", allow_empty=True)
        if len(token) > 128:
            raise ProtocolError(E_BAD_REQUEST, "token 长度必须 ≤128")
    for field in ("owner_id", "owner_name"):
        if msg.get(field) is not None:
            _need_plain_str(msg, field, allow_empty=True)


def _validate_room_close(msg: dict) -> None:
    room_id = _need_str_max(msg, "room_id", 64)
    if not room_id:
        raise ProtocolError(E_BAD_REQUEST, "room_id 不能为空")


def _validate_room_list_result(msg: dict) -> None:
    rooms = msg.get("rooms")
    if not isinstance(rooms, list):
        raise ProtocolError(E_BAD_REQUEST, "字段 rooms 必须是数组")
    for item in rooms:
        if not isinstance(item, dict):
            raise ProtocolError(E_BAD_REQUEST, "rooms 的元素必须是对象")
        _need_str(item, "room_id")
        _need_plain_str(item, "title", allow_empty=True)
        _need_str(item, "room_state")
        for field in ("online", "capacity"):
            if item.get(field) is not None:
                _need_int(item, field)
        # v1.18 房间归属（可选，旧服务端不带）：学生端按教师筛选房间用
        for field in ("owner_id", "owner_name"):
            if item.get(field) is not None:
                _need_plain_str(item, field, allow_empty=True)


def _validate_room_created(msg: dict) -> None:
    _need_str(msg, "room_id")
    _need_str(msg, "title")
    _need_str(msg, "room_state")
    for field in ("owner_id", "owner_name", "previous_room_id"):
        if msg.get(field) is not None:
            _need_plain_str(msg, field, allow_empty=True)


def _validate_room_closed(msg: dict) -> None:
    _need_str(msg, "room_id")
    _need_plain_str(msg, "archived_room_id", allow_empty=True)


def _validate_pong(msg: dict) -> None:
    _need_int(msg, "server_ts")


def _validate_error(msg: dict) -> None:
    _need_int(msg, "code")
    _need_plain_str(msg, "msg", allow_empty=True)
    _need_plain_str(msg, "ref_msg_id", allow_empty=True)


# ---------------------------------------------------------------- v1.23 聊天


def _validate_chat_send(msg: dict) -> None:
    """上行发送：只判形状；禁言/答题锁定/目标是否存在一律由服务端 ChatManager 判定。"""
    scope = _need_str(msg, "scope")
    if scope not in VALID_CHAT_SCOPES:
        raise ProtocolError(E_BAD_REQUEST, "scope 必须是 room 或 private")
    # v1.24：`to` 在协议表里是**可选**（学生留空 = 发给老师）。
    # 此前用 `_need_plain_str` 会对缺省值 None 直接 1009，导致按文档实现的客户端全废。
    if msg.get("to") is not None:
        _need_plain_str(msg, "to", allow_empty=True)
    text = _need_plain_str(msg, "text")
    if not text.strip():
        raise ProtocolError(E_BAD_REQUEST, "text 不能为空")
    if len(text) > CHAT_MAX_CHARS:
        raise ProtocolError(E_BAD_REQUEST, f"text 长度不能超过 {CHAT_MAX_CHARS}")
    _need_str_max(msg, "client_msg_id", 64)
    if msg.get("mentions") is not None:
        mentions = _need_str_list(msg, "mentions")
        if len(mentions) > CHAT_MAX_MENTIONS:
            raise ProtocolError(E_BAD_REQUEST, f"mentions 最多 {CHAT_MAX_MENTIONS} 项")
    if msg.get("anonymous") is not None:
        _need_bool(msg, "anonymous")


def _validate_chat_mute(msg: dict) -> None:
    scope = _need_str(msg, "scope")
    if scope not in VALID_CHAT_MUTE_SCOPES:
        raise ProtocolError(E_BAD_REQUEST, "scope 必须是 all 或 student")
    if scope == "student":
        _need_str_max(msg, "student_id", 64)
    _need_bool(msg, "muted")


def _validate_chat_history(msg: dict) -> None:
    scope = _need_str(msg, "scope")
    if scope not in VALID_CHAT_SCOPES:
        raise ProtocolError(E_BAD_REQUEST, "scope 必须是 room 或 private")
    if scope == CHAT_SCOPE_PRIVATE:
        _need_plain_str(msg, "peer_id", allow_empty=True)
    if msg.get("limit") is not None:
        limit = _need_int(msg, "limit")
        if not 1 <= limit <= 200:
            raise ProtocolError(E_BAD_REQUEST, "limit 必须是 1~200")
    if msg.get("before_seq") is not None:
        _need_int(msg, "before_seq")


def _validate_chat_message(msg: dict) -> None:
    _need_int(msg, "seq")
    scope = _need_str(msg, "scope")
    if scope not in VALID_CHAT_SCOPES:
        raise ProtocolError(E_BAD_REQUEST, "scope 非法")
    _need_str(msg, "sender_id")
    _need_plain_str(msg, "sender_name", allow_empty=True)
    role = _need_str(msg, "sender_role")
    if role not in VALID_ROLES:
        raise ProtocolError(E_BAD_REQUEST, "sender_role 必须是 student 或 teacher")
    if msg.get("to") is not None:
        _need_plain_str(msg, "to", allow_empty=True)
    _need_plain_str(msg, "text", allow_empty=True)
    _need_int(msg, "ts")
    if msg.get("mentions") is not None:
        _need_str_list(msg, "mentions")
    if msg.get("anonymous") is not None:
        _need_bool(msg, "anonymous")
    if msg.get("client_msg_id") is not None:
        _need_plain_str(msg, "client_msg_id", allow_empty=True)


def _validate_chat_state(msg: dict) -> None:
    _need_bool(msg, "mute_all")
    _need_bool(msg, "locked")
    _need_int(msg, "max_chars")
    _need_bool(msg, "can_broadcast")
    if msg.get("muted") is not None:
        _need_bool(msg, "muted")
    if msg.get("muted_ids") is not None:
        _need_str_list(msg, "muted_ids")


def _validate_chat_history_result(msg: dict) -> None:
    scope = _need_str(msg, "scope")
    if scope not in VALID_CHAT_SCOPES:
        raise ProtocolError(E_BAD_REQUEST, "scope 非法")
    _need_plain_str(msg, "peer_id", allow_empty=True)
    items = msg.get("messages")
    if not isinstance(items, list):
        raise ProtocolError(E_BAD_REQUEST, "messages 必须是数组")
    for item in items:
        if not isinstance(item, dict):
            raise ProtocolError(E_BAD_REQUEST, "messages 的元素必须是对象")
        _validate_chat_message(item)
    if msg.get("has_more") is not None:
        _need_bool(msg, "has_more")


_VALIDATORS = {
    JOIN: _validate_join,
    SUBMIT: _validate_submit,
    RESYNC: _validate_resync,
    PING: lambda msg: None,
    Q_START: _validate_q_start,
    Q_BATCH: _validate_q_batch,
    Q_CLOSE: _validate_qid_only,
    Q_DEFINE: _validate_q_define,
    Q_DELETE: _validate_qid_only,
    ROOM_NEW: lambda msg: None,
    ROOM_LIST: _validate_room_list,
    ROOM_CREATE: _validate_room_create,
    ROOM_CLOSE: _validate_room_close,
    WELCOME: _validate_welcome,
    Q_STARTED: _validate_q_started,
    BATCH_STARTED: _validate_batch_started,
    Q_DEFINED: _validate_q_defined,
    Q_REMOVED: _validate_qid_only,
    SUBMIT_ACK: _validate_submit_ack,
    SUBMIT_DUP: _validate_submit_dup,
    STATS: _validate_stats,
    Q_CLOSED: _validate_q_closed,
    RESYNC_STATE: _validate_resync_state,
    ROOM_RESET: _validate_room_reset,
    ROOM_LIST_RESULT: _validate_room_list_result,
    ROOM_CREATED: _validate_room_created,
    ROOM_CLOSED: _validate_room_closed,
    CHAT_SEND: _validate_chat_send,
    CHAT_MUTE: _validate_chat_mute,
    CHAT_HISTORY: _validate_chat_history,
    CHAT_MESSAGE: _validate_chat_message,
    CHAT_STATE: _validate_chat_state,
    CHAT_HISTORY_RESULT: _validate_chat_history_result,
    PONG: _validate_pong,
    ERROR: _validate_error,
}


def validate(msg: dict) -> None:
    """校验通用字段与消息类型字段；失败抛 ProtocolError(E_BAD_REQUEST)。"""
    if not isinstance(msg, dict):
        raise ProtocolError(E_BAD_REQUEST, "消息必须是 JSON 对象")

    _need_str(msg, "msg_id")
    msg_type = _need_str(msg, "type")
    _need_int(msg, "ts")
    _need_str(msg, "room_id")

    validator = _VALIDATORS.get(msg_type)
    if validator is None:
        raise ProtocolError(E_BAD_REQUEST, f"未知消息类型 {msg_type!r}")
    validator(msg)
