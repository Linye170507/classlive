"""多房间运行上下文。

每个房间拥有**独立**的题目状态机、统计聚合与会话注册表：
- 会话键 `student_id` 只在房间内唯一，因此同一学号可同时出现在多个房间；
- 广播 / STATS / 名单只遍历本房间 `registry`，跨房间零泄漏；
- 截止定时器用 `timer_key(qid)` 把 `room_id` 编进 key，不同房间的同名题号互不干扰。
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .chat import ChatManager
from .registry import SessionRegistry
from .room import RoomManager
from .stats import StatsAggregator


@dataclass
class RoomContext:
    room_id: str
    title: str
    room: RoomManager
    stats: StatsAggregator
    registry: SessionRegistry
    # 最近一次发题的 qid（RESYNC / STATS 的兜底引用）
    last_qid: str = ""
    # 从 DB 恢复出上一轮课堂进度时为 True，教师端据此询问是否新建课堂
    restored_history: bool = False
    # 当前批量发题是否按学生随机题序（重连补发 BATCH_STARTED 时按同一规则重排）
    batch_shuffle: bool = False
    # 本房间教师上传的自定义题号（config 之外）
    custom_qids: set[str] = field(default_factory=set)
    # 本房间被删除的题号墓碑：题号分配不得复用
    removed_qids: set[str] = field(default_factory=set)
    # v1.18 房间归属：创建者。空串表示内置房间（config 预置），任何人都不能删除
    owner_id: str = ""
    owner_name: str = ""
    # v1.23 房间聊天：服务端权威的序号/禁言/历史缓冲（由 ClassLiveServer 注入，可为 None）
    chat: ChatManager | None = None

    def timer_key(self, qid: str) -> str:
        """截止定时器 key：`room_id` 与 `qid` 用不可见分隔符拼装，避免歧义。"""
        return f"{self.room_id}\x1f{qid}"

    @classmethod
    def build(
        cls,
        room_id: str,
        title: str,
        questions: list[dict],
        registry: SessionRegistry,
        *,
        owner_id: str = "",
        owner_name: str = "",
    ) -> "RoomContext":
        room = RoomManager(room_id, title, questions)
        return cls(
            room_id=room_id,
            title=title,
            room=room,
            stats=StatsAggregator(room.option_keys),
            registry=registry,
            owner_id=owner_id,
            owner_name=owner_name,
        )
