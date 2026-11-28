"""客户端本地补交缓存（W3 / 协议 R9）：`pending.json` + 补交决策。

这不是线上协议的一部分——服务端永不读写该文件，只在 `RESYNC_STATE` 里告诉客户端
「这题是否已计票、是否还 LIVE」。本模块只负责两件事：

1. `PendingStore`：把「已选未交（draft）」「已点提交但没收到终态（sent）」的意图同步落盘，
   读到损坏/版本不符的文件时隔离为 `pending.bad-<ts>.json` 并返回 `None`（不抛异常）；
2. `flush_decision`：用服务端快照判断「等下一题 / 已计票 / 已结束 / 放弃 / 补交」，
   **不含任何本地时钟比较**（是否超时只由服务端的 1005 判定）。

字段契约见 `docs/protocol.md` R9。
"""

from __future__ import annotations

import json
import logging
import os
import random
import tempfile
import time
from pathlib import Path

VERSION = 1
VALID_STATES = frozenset({"draft", "sent"})
VALID_TYPES = frozenset({"single", "multi", "fill"})
GIVE_UP_ATTEMPTS = 3
FLUSH_JITTER_MAX = 0.3

log = logging.getLogger("classlive.pending")


def now_ms() -> int:
    """当前 UTC 毫秒时间戳。"""
    return int(time.time() * 1000)


def flush_delay() -> float:
    """补交前的随机抖动（0~300ms），把重连风暴摊开。"""
    return random.uniform(0.0, FLUSH_JITTER_MAX)


def flush_decision(
    pending: dict | None,
    resync: dict,
    *,
    auto_submit_draft: bool = False,
) -> str:
    """返回 'wait' | 'landed' | 'dead' | 'give_up' | 'flush'（唯一实现，两端共用同一逻辑）。"""
    if not pending:
        return "wait"
    if resync.get("qid") != pending.get("qid"):
        return "wait"  # 不是本题：等下一题 / 下次重连
    if resync.get("my_submission"):
        return "landed"  # 服务端已在库
    if resync.get("room_state") != "ACTIVE":
        return "dead"
    if not resync.get("deadline_ts"):
        return "dead"  # 没有 LIVE 题
    if int(pending.get("attempts", 0)) >= GIVE_UP_ATTEMPTS:
        return "give_up"
    if pending.get("state") == "draft" and not auto_submit_draft:
        return "wait"  # 草稿默认不代交
    return "flush"


def _valid_answer(answer) -> bool:
    if isinstance(answer, str):
        return bool(answer)
    if isinstance(answer, list):
        return bool(answer) and all(isinstance(x, str) and x for x in answer)
    return False


class PendingStore:
    """单个学生的补交缓存：`<root>/<student_id>/pending.json`。"""

    def __init__(self, root: str | Path, student_id: str):
        self.root = Path(root)
        self.student_id = str(student_id)
        self.dir = self.root / self.student_id
        self.path = self.dir / "pending.json"

    # ------------------------------------------------------------------ 读写
    def load(self) -> dict | None:
        """读缓存；缺失返回 None，损坏/版本不符则隔离为 `pending.bad-*.json`。"""
        if not self.path.exists():
            return None
        try:
            with open(self.path, encoding="utf-8") as fp:
                data = json.load(fp)
        except (OSError, json.JSONDecodeError) as exc:
            self._quarantine(f"read:{exc}")
            return None
        if not isinstance(data, dict):
            self._quarantine("not_object")
            return None
        problem = self._check(data)
        if problem is not None:
            self._quarantine(problem)
            return None
        return data

    def save(
        self,
        *,
        qid: str,
        qtype: str,
        answer,
        state: str,
        nonce: str = "",
    ) -> dict:
        """新建或覆盖缓存；`state="sent"` 必须带 nonce（由调用方生成一次后复用）。"""
        if not isinstance(qid, str) or not qid:
            raise ValueError("qid 必须是非空字符串")
        if qtype not in VALID_TYPES:
            raise ValueError(f"未知题型 {qtype!r}")
        if state not in VALID_STATES:
            raise ValueError(f"未知 pending 状态 {state!r}")
        if not _valid_answer(answer):
            raise ValueError("answer 必须是非空字符串或非空字符串数组")
        if state == "sent" and not nonce:
            raise ValueError("state=sent 时必须提供 nonce")

        now = now_ms()
        previous = self.load()
        if previous is not None and previous.get("qid") == qid:
            created_ts = int(previous["created_ts"])
            attempts = int(previous.get("attempts", 0))
            last_error = previous.get("last_error")
            nonce = nonce or str(previous.get("nonce", ""))
            if state == "sent" and not nonce:
                raise ValueError("state=sent 时必须提供 nonce")
        else:
            created_ts = now
            attempts = 0
            last_error = None

        data = {
            "version": VERSION,
            "student_id": self.student_id,
            "qid": qid,
            "type": qtype,
            "answer": answer,
            "state": state,
            "nonce": nonce,
            "created_ts": created_ts,
            "updated_ts": now,
            "attempts": attempts,
            "last_error": last_error,
        }
        self._atomic_write(data)
        return data

    def mark_sent(self, nonce: str) -> None:
        """draft → sent：保留 qid/type/answer，只补 nonce 与 updated_ts。"""
        if not nonce:
            raise ValueError("mark_sent 必须提供 nonce")
        data = self.load()
        if data is None:
            return
        data["state"] = "sent"
        data["nonce"] = str(nonce)
        data["updated_ts"] = now_ms()
        self._atomic_write(data)

    def record_attempt(self, code: int | None = None) -> int:
        """每次补交 +1；返回当前 attempts。没有缓存时返回 0。"""
        data = self.load()
        if data is None:
            return 0
        data["attempts"] = int(data.get("attempts", 0)) + 1
        data["last_error"] = code
        data["updated_ts"] = now_ms()
        self._atomic_write(data)
        return int(data["attempts"])

    def note_error(self, code: int | None) -> None:
        """只刷新 last_error（可重试错误既保留缓存也不额外消耗 attempts）。"""
        data = self.load()
        if data is None:
            return
        data["last_error"] = code
        data["updated_ts"] = now_ms()
        self._atomic_write(data)

    def clear(self, reason: str = "") -> None:
        """幂等删除；失败只记日志。"""
        try:
            self.path.unlink()
        except FileNotFoundError:
            return
        except OSError as exc:
            log.warning("PENDING_CLEAR_FAIL reason=%s path=%s err=%s", reason, self.path, exc)
            return
        log.info("PENDING_CLEAR reason=%s student=%s", reason, self.student_id)

    # ------------------------------------------------------------------ 内部
    def _check(self, data: dict) -> str | None:
        if data.get("version") != VERSION:
            return "version"
        if data.get("student_id") != self.student_id:
            return "student_id"
        if not isinstance(data.get("qid"), str) or not data["qid"]:
            return "qid"
        if data.get("type") not in VALID_TYPES:
            return "type"
        if not _valid_answer(data.get("answer")):
            return "answer"
        if data.get("state") not in VALID_STATES:
            return "state"
        nonce = data.get("nonce", "")
        if not isinstance(nonce, str):
            return "nonce"
        if data["state"] == "sent" and not nonce:
            return "nonce"
        attempts = data.get("attempts")
        if isinstance(attempts, bool) or not isinstance(attempts, int) or attempts < 0:
            return "attempts"
        for field in ("created_ts", "updated_ts"):
            if isinstance(data.get(field), bool) or not isinstance(data.get(field), int):
                return field
        last_error = data.get("last_error")
        if last_error is not None and (isinstance(last_error, bool) or not isinstance(last_error, int)):
            return "last_error"
        return None

    def _quarantine(self, why: str) -> None:
        """把损坏文件改名为 `pending.bad-<ts>.json`，避免下次启动反复报错。"""
        ts = now_ms()
        target = self.dir / f"pending.bad-{ts}.json"
        counter = 0
        while target.exists():
            counter += 1
            target = self.dir / f"pending.bad-{ts}-{counter}.json"
        try:
            os.replace(self.path, target)
        except OSError as exc:
            log.warning("PENDING_QUARANTINE_FAIL why=%s err=%s", why, exc)
            return
        log.warning("PENDING_QUARANTINE why=%s path=%s", why, target)

    def _atomic_write(self, data: dict) -> None:
        """临时文件 + os.replace 原子替换（与 sim_worker 同写法，避免读到半个 JSON）。"""
        self.dir.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=str(self.dir), prefix="pending.", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fp:
                json.dump(data, fp, ensure_ascii=False)
            os.replace(tmp, self.path)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
