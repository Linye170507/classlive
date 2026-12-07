"""房间聊天（v1.23）：权限判定、序号分配、禁言状态与热数据缓冲。

设计取舍：
- **权限只在服务端判定**：客户端把输入框置灰只是提示，禁言/LIVE 锁定/私聊可见性
  一律由本模块裁决，避免「改客户端就能破禁言」。
- **序号在内存分配、记录异步落库**：聊天是高频写，不能占用 `db-writer` 的同步等待
  （否则一次聊天会把同房间的答题提交一起卡住）。
- **热数据留在内存环形缓冲**：历史查询走内存，避免每次打开聊天窗口都排队等 DB。
"""

from __future__ import annotations

import threading
from collections import deque

from protocol import messages
from protocol.errors import (
    E_BAD_REQUEST,
    E_CHAT_MUTED,
    E_ROLE_FORBIDDEN,
    ProtocolError,
)

SCOPE_ROOM = messages.CHAT_SCOPE_ROOM
SCOPE_PRIVATE = messages.CHAT_SCOPE_PRIVATE

# 课堂频道保留 200 条、每个私聊线程保留 100 条：足够翻看，又不至于把内存撑大。
ROOM_BUFFER = 200
DM_BUFFER = 100
MAX_HISTORY_LIMIT = 200


def dm_thread_id(student_id: str) -> str:
    """私聊线程键：以**学生**为主体，老师端多个标签页看到的是同一条会话。"""
    return f"dm:{student_id}"


def thread_of(scope: str, *, sender_role: str, sender_id: str, to: str) -> str:
    """由发送方角色推出线程键：老师发 → 目标学生；学生发 → 自己。"""
    if scope == SCOPE_ROOM:
        return "room"
    peer = to if sender_role != messages.ROLE_STUDENT else sender_id
    return dm_thread_id(peer)


class ChatManager:
    def __init__(
        self,
        room_id: str,
        store,
        *,
        max_chars: int = messages.CHAT_MAX_CHARS,
        student_can_broadcast: bool = True,
        mute_during_live: bool = True,
        room_buffer: int = ROOM_BUFFER,
        dm_buffer: int = DM_BUFFER,
    ):
        self.room_id = room_id
        self.store = store
        self.max_chars = int(max_chars)
        self.student_can_broadcast = bool(student_can_broadcast)
        self.mute_during_live = bool(mute_during_live)
        # v1.24：缓冲条数可配（大班/长课能翻到更早记录），并做下限保护避免配成 0
        self.room_buffer = max(20, int(room_buffer))
        self.dm_buffer = max(10, int(dm_buffer))
        self._lock = threading.RLock()
        self.seq = 0
        self.mute_all = False
        self.muted_ids: set[str] = set()
        self.room_log: deque[dict] = deque(maxlen=self.room_buffer)
        self.dm_log: dict[str, deque[dict]] = {}
        self._restore()

    # ------------------------------------------------------------------ 恢复
    def _restore(self) -> None:
        """重启恢复序号/禁言/最近记录；失败只告警，聊天不能阻塞房间恢复。"""
        try:
            state = self.store.load_chat_state(self.room_id)
            recent = self.store.load_chat_recent(
                self.room_id, limit=max(self.room_buffer, self.dm_buffer)
            )
        except Exception:  # noqa: BLE001 - 读失败按空状态处理，不阻断开服
            return
        with self._lock:
            self.seq = int(state.get("seq") or 0)
            self.mute_all = bool(state.get("mute_all"))
            self.muted_ids = set(state.get("muted_ids") or [])
            # 私聊记录按线程回填，保证老师重开客户端还能看到上下文
            for item in recent:
                self._buffer_unlocked(item)

    # ------------------------------------------------------------------ 权限
    def is_muted(self, student_id: str) -> bool:
        with self._lock:
            return self.mute_all or student_id in self.muted_ids

    def ensure_can_send(self, *, role: str, student_id: str, scope: str, live: bool) -> None:
        """发送前的唯一闸门；任何一条不满足都抛 `ProtocolError`。

        - 教师：不受禁言与 LIVE 限制；
        - 私聊：不受禁言与 LIVE 限制（决策 3）；
        - 频道：受 `student_can_broadcast`、LIVE 锁定、全员/单人禁言三重约束。
        """
        if scope not in (SCOPE_ROOM, SCOPE_PRIVATE):
            raise ProtocolError(E_BAD_REQUEST, "scope 必须是 room 或 private")
        if role != messages.ROLE_STUDENT:
            return
        if scope == SCOPE_PRIVATE:
            return
        if not self.student_can_broadcast:
            raise ProtocolError(E_ROLE_FORBIDDEN, "本课堂学生不能在频道发言")
        if live and self.mute_during_live:
            raise ProtocolError(E_CHAT_MUTED, "答题进行中，课堂频道暂时只读")
        if self.is_muted(student_id):
            raise ProtocolError(E_CHAT_MUTED, "老师已开启禁言")

    # ------------------------------------------------------------------ 写入
    def append(
        self,
        *,
        scope: str,
        sender_id: str,
        sender_name: str,
        sender_role: str,
        to: str,
        text: str,
        mentions: list[str],
        anonymous: bool,
        ts: int,
    ) -> dict:
        """分配序号、写内存缓冲、异步落库，返回可直接塞进 `CHAT_MESSAGE` 的字段。"""
        with self._lock:
            self.seq += 1
            seq = self.seq
        payload = {
            "seq": seq,
            "scope": scope,
            "sender_id": sender_id,
            "sender_name": sender_name,
            "sender_role": sender_role,
            "to": to,
            "text": text,
            "mentions": list(mentions),
            "anonymous": bool(anonymous),
            "ts": int(ts),
        }
        item = dict(
            payload,
            room_id=self.room_id,
            thread_id=thread_of(
                scope, sender_role=sender_role, sender_id=sender_id, to=to
            ),
        )
        with self._lock:
            self._buffer_unlocked(item)
        self.store.append_chat(
            room_id=self.room_id,
            seq=seq,
            scope=scope,
            thread_id=item["thread_id"],
            sender_id=sender_id,
            sender_name=sender_name,
            sender_role=sender_role,
            to=to,
            text=text,
            mentions=payload["mentions"],
            anonymous=payload["anonymous"],
            ts=payload["ts"],
        )
        return payload

    def discard(self, seq: int) -> None:
        """回滚一次「已分配序号、但一个收件人都没送到」的写入。

        场景：学生私聊老师时 `append()` 先落库，随后逐个 `send()` 全部失败（连接刚断
        或写缓冲溢出），服务端要回 1015（未送达）。既然没送达，库里就不该留这条记录，
        否则协议里「未送达 → 不落库」的承诺与实现不一致。

        - 内存缓冲删掉该条，避免历史里出现「谁都收不到」的幽灵消息；
        - `seq` 只有在它仍是最后一个号时才回退，保证序号连续又不干扰并发写入；
        - DB 侧交给 `Store.delete_chat`，在同一条写队列里抵消那次 INSERT。
        """
        with self._lock:
            self._drop_unlocked(seq)
            if self.seq == seq:
                self.seq = seq - 1
        self.store.delete_chat(self.room_id, seq)

    def _drop_unlocked(self, seq: int) -> None:
        """按序号从内存缓冲里摘掉一条（调用方负责持锁）。"""
        decks = [self.room_log, *self.dm_log.values()]
        for deck in decks:
            for index, item in enumerate(deck):
                if int(item.get("seq", -1)) == seq:
                    del deck[index]
                    return

    def _buffer_unlocked(self, item: dict) -> None:
        if item["scope"] == SCOPE_ROOM:
            self.room_log.append(item)
            return
        thread = str(item.get("thread_id") or thread_of(
            item["scope"],
            sender_role=item["sender_role"],
            sender_id=item["sender_id"],
            to=item.get("to", ""),
        ))
        bucket = self.dm_log.get(thread)
        if bucket is None:
            bucket = deque(maxlen=self.dm_buffer)
            self.dm_log[thread] = bucket
        bucket.append(item)

    # ------------------------------------------------------------------ 禁言
    def set_mute(self, scope: str, student_id: str, muted: bool) -> None:
        """scope=all 改全员开关；scope=student 增删单人名单。整份快照异步落库。"""
        with self._lock:
            if scope == "all":
                self.mute_all = bool(muted)
            elif muted:
                self.muted_ids.add(student_id)
            else:
                self.muted_ids.discard(student_id)
            snapshot_all = self.mute_all
            snapshot_ids = set(self.muted_ids)
        self.store.save_chat_mute(self.room_id, snapshot_all, snapshot_ids)

    def state(self) -> dict:
        with self._lock:
            return {"mute_all": self.mute_all, "muted_ids": set(self.muted_ids)}

    # ------------------------------------------------------------------ 历史
    def history(
        self, *, scope: str, peer_id: str = "", limit: int = 50, before_seq: int = 0
    ) -> list[dict]:
        limit = max(1, min(int(limit), MAX_HISTORY_LIMIT))
        with self._lock:
            if scope == SCOPE_ROOM:
                items = list(self.room_log)
            else:
                items = list(self.dm_log.get(dm_thread_id(peer_id), ()))
        if before_seq > 0:
            items = [item for item in items if int(item["seq"]) < before_seq]
        return items[-limit:]
