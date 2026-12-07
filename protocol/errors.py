"""应用层错误码与异常定义（服务端/客户端共用，禁止在业务代码硬编码码值）。"""

E_ROOM_NOT_FOUND = 1001
E_AUTH_FAILED = 1002
E_ROOM_LOCKED = 1003
E_Q_NOT_LIVE = 1004
E_DEADLINE_PASSED = 1005
E_UNKNOWN_QID = 1006
E_INVALID_ANSWER = 1007
E_FRAME_TOO_LARGE = 1008
E_BAD_REQUEST = 1009
E_ROLE_FORBIDDEN = 1010
# v1.11：服务端内部持久化/读取失败，必须与「请求格式错误」区分开，
# 否则教师端会把数据风险提示成自己填错了参数（复测 A1/B11）。
E_PERSIST_FAILED = 1011
# v1.12：单连接消息速率超过令牌桶额度（P0-4），与「请求格式错误」区分，客户端应退避后重试。
E_RATE_LIMITED = 1012
# v1.13：房间在线人数达到配额；学生应提示「换教室」而不是重试同一房间。
E_ROOM_FULL = 1013
# v1.23：聊天。被禁言（或被 LIVE 期间锁定）不能发频道消息；与「格式错误」「限流」区分开，
# 客户端据此把提示显示在聊天区，而不是误判成整条连接出错。
E_CHAT_MUTED = 1014
# v1.23：私聊对象不在线（DEAD/已离开）。消息未送达，不应假装成功。
E_CHAT_TARGET_OFFLINE = 1015

ERROR_NAMES = {
    E_ROOM_NOT_FOUND: "E_ROOM_NOT_FOUND",
    E_AUTH_FAILED: "E_AUTH_FAILED",
    E_ROOM_LOCKED: "E_ROOM_LOCKED",
    E_Q_NOT_LIVE: "E_Q_NOT_LIVE",
    E_DEADLINE_PASSED: "E_DEADLINE_PASSED",
    E_UNKNOWN_QID: "E_UNKNOWN_QID",
    E_INVALID_ANSWER: "E_INVALID_ANSWER",
    E_FRAME_TOO_LARGE: "E_FRAME_TOO_LARGE",
    E_BAD_REQUEST: "E_BAD_REQUEST",
    E_ROLE_FORBIDDEN: "E_ROLE_FORBIDDEN",
    E_PERSIST_FAILED: "E_PERSIST_FAILED",
    E_RATE_LIMITED: "E_RATE_LIMITED",
    E_ROOM_FULL: "E_ROOM_FULL",
    E_CHAT_MUTED: "E_CHAT_MUTED",
    E_CHAT_TARGET_OFFLINE: "E_CHAT_TARGET_OFFLINE",
}

ERROR_TEXT = {
    E_ROOM_NOT_FOUND: "房间不存在",
    E_AUTH_FAILED: "会话凭证无效或未加入房间",
    E_ROOM_LOCKED: "房间已锁定：有题目正在答题中，请先收卷",
    E_Q_NOT_LIVE: "题目未开始或已结束",
    E_DEADLINE_PASSED: "已超过本题截止时间",
    E_UNKNOWN_QID: "题号不存在",
    E_INVALID_ANSWER: "答案非法：不符合本题题型要求（选项不在范围/多选条数/填空内容）",
    E_FRAME_TOO_LARGE: "帧长度超过 64 KB 上限",
    E_BAD_REQUEST: "请求格式不合法：JSON 解析失败或字段缺失/类型错误",
    E_ROLE_FORBIDDEN: "当前角色无权执行该操作",
    E_PERSIST_FAILED: "服务端状态未持久化：请检查磁盘/数据库，重启后当前进度可能丢失",
    E_RATE_LIMITED: "消息发送过快：已超过单连接速率上限，请退避后重试",
    E_ROOM_FULL: "房间在线人数已达上限，请加入其他房间",
    E_CHAT_MUTED: "当前不能发送频道消息：老师已禁言或答题进行中",
    E_CHAT_TARGET_OFFLINE: "对方已离线，消息未送达",
}


class ProtocolError(Exception):
    """协议层业务异常；code 必须是 errors.py 中定义的 1001~1011 之一。"""

    def __init__(self, code: int, msg: str | None = None, ref_msg_id: str | None = None):
        self.code = code
        self.msg = msg or ERROR_TEXT.get(code, "未知协议错误")
        self.ref_msg_id = ref_msg_id
        name = ERROR_NAMES.get(code, "E_UNKNOWN")
        super().__init__(f"[{code} {name}] {self.msg}")


class IncompleteFrame(Exception):
    """缓冲区中的数据不足一个完整帧，调用方应继续 recv 后重试 decode。"""
