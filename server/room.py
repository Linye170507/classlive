"""房间/题目状态机（服务端权威）：所有时间与状态只在这里做判定。

房间：IDLE --Q_START--> ACTIVE --Q_CLOSE--> 无剩余题则 CLOSED，否则回 IDLE
题目：DRAFT --Q_START--> LIVE --Q_CLOSE/deadline--> CLOSED

说明：文档第 3.6 节的房间图只画了 IDLE→ACTIVE→CLOSED。演示脚本需要连续发两题，
因此收卷后若仍有 DRAFT 题，房间回到 IDLE 以便再次发题；这一条已记入 protocol.md 变更日志。
"""

from __future__ import annotations

import re
import threading
import time
import unicodedata
from contextlib import contextmanager

from protocol.errors import (
    E_BAD_REQUEST,
    E_DEADLINE_PASSED,
    E_INVALID_ANSWER,
    E_Q_NOT_LIVE,
    E_ROOM_LOCKED,
    E_UNKNOWN_QID,
    ProtocolError,
)
from protocol.messages import Q_FILL, Q_MULTI, Q_SINGLE, VALID_QTYPES

ROOM_IDLE = "IDLE"
ROOM_ACTIVE = "ACTIVE"
ROOM_CLOSED = "CLOSED"

Q_DRAFT = "DRAFT"
Q_LIVE = "LIVE"
Q_CLOSED = "CLOSED"

ANSWER_MAX_CHARS = 40
MULTI_MAX_ITEMS = 4
FILL_MAX_ACCEPTS = 8


def normalize_text(value: str) -> str:
    """填空答案归一化：NFKC（全角→半角）+ 去空白 + casefold（大小写无关）。"""
    return re.sub(r"\s+", "", unicodedata.normalize("NFKC", value)).casefold()


class Question:
    def __init__(
        self,
        qid: str,
        stem: str,
        options: list[str],
        correct: str,
        duration_s: int,
        *,
        qtype: str = Q_SINGLE,
        accept: tuple[str, ...] = (),
    ):
        self.qid = qid
        self.qtype = qtype
        self.stem = stem
        self.options = options
        self.correct = correct
        self.duration_s = duration_s
        self.accept = tuple(accept)
        self.accept_norm = frozenset(normalize_text(item) for item in self.accept)
        self.state = Q_DRAFT
        self.started_at: int | None = None
        self.deadline_ts: int | None = None
        self.closed_at: int | None = None

    @property
    def keys(self) -> tuple[str, ...]:
        """本题选项键；填空没有选项 → 空元组。"""
        return tuple(chr(ord("A") + i) for i in range(len(self.options)))

    def start(self) -> None:
        now_ms = int(time.time() * 1000)
        self.state = Q_LIVE
        self.started_at = now_ms
        self.deadline_ts = now_ms + self.duration_s * 1000

    def close(self) -> None:
        self.state = Q_CLOSED
        self.closed_at = int(time.time() * 1000)

    def public_payload(self) -> dict:
        return {
            "qid": self.qid,
            "qtype": self.qtype,
            "stem": self.stem,
            "options": list(self.options),
            "deadline_ts": self.deadline_ts,
        }


class RoomManager:
    def __init__(self, room_id: str, title: str, questions: list[dict]):
        self.room_id = room_id
        self.title = title
        self.state = ROOM_IDLE
        self._lock = threading.RLock()
        self._questions: dict[str, Question] = {}
        normalized = self._validate_config(questions)
        for item in normalized:
            qid = item["qid"]
            if qid in self._questions:
                raise ValueError(f"config.json 中存在重复 qid: {qid}")
            self._questions[qid] = Question(
                qid=qid,
                stem=item["stem"],
                options=list(item["options"]),
                correct=item["correct"],
                duration_s=int(item.get("duration_s", 60)),
                qtype=item["qtype"],
                accept=tuple(item["accept"]),
            )

    def add_question(self, item: dict) -> Question:
        """运行时添加题目（教师上传）：复用 config 校验口径，重复 qid 或非法题面抛 ValueError。"""
        normalized = self._validate_config([item])[0]
        with self._lock:
            if normalized["qid"] in self._questions:
                raise ValueError(f"qid {normalized['qid']} 已存在")
            question = Question(
                qid=normalized["qid"],
                stem=normalized["stem"],
                options=list(normalized["options"]),
                correct=normalized["correct"],
                duration_s=int(normalized["duration_s"]),
                qtype=normalized["qtype"],
                accept=tuple(normalized["accept"]),
            )
            self._questions[question.qid] = question
            return question

    def remove_question(self, qid: str, *, require_draft: bool = False) -> Question | None:
        """移除题目；`require_draft=True` 时拒绝删除已发题/已收卷的题。"""
        with self._lock:
            question = self._questions.get(qid)
            if question is None:
                return None
            if require_draft and question.state != Q_DRAFT:
                raise ProtocolError(
                    E_Q_NOT_LIVE, f"题目 {qid} 已开始或已结束，不能删除"
                )
            return self._questions.pop(qid, None)

    def update_question(self, qid: str, item: dict) -> Question:
        """修改未发题题目的题面/答案/时长；已发题或已收卷返回 1004。"""
        payload = dict(item)
        payload["qid"] = qid
        normalized = self._validate_config([payload])[0]
        with self._lock:
            question = self._questions.get(qid)
            if question is None:
                raise ProtocolError(E_UNKNOWN_QID)
            if question.state != Q_DRAFT:
                raise ProtocolError(E_Q_NOT_LIVE, f"题目 {qid} 已开始或已结束，不能修改")
            question.qtype = normalized["qtype"]
            question.stem = normalized["stem"]
            question.options = list(normalized["options"])
            question.correct = normalized["correct"]
            question.accept = tuple(normalized["accept"])
            question.accept_norm = frozenset(normalize_text(x) for x in question.accept)
            question.duration_s = int(normalized["duration_s"])
            return question

    @staticmethod
    def _validate_config(questions: list[dict]) -> list[dict]:
        """启动即按题型校验配置，返回规范化后的题目列表（失败即拒绝启动）。

        规则（见 W4 方案 §2.2）：
        - single：options 2~4 个，correct ∈ keys，accept 必须为空；
        - multi：options 2~4 个，correct 是逗号串、元素 ∈ keys、≥1 个，写回前排序去重；
        - fill：options 必须为空数组，correct == accept[0]，accept 1~8 条、每条 ≤40 字符、去重；
        - 不再要求跨题选项数一致（option_keys 已按 qid 取键）。
        """
        if not questions:
            raise ValueError("config.json 必须至少包含一道题")

        normalized: list[dict] = []
        seen_qids: set[str] = set()
        for index, item in enumerate(questions, start=1):
            qid = item.get("qid")
            if not isinstance(qid, str) or not qid.strip():
                raise ValueError(f"第 {index} 题缺少有效 qid")
            if qid in seen_qids:
                raise ValueError(f"config.json 中存在重复 qid: {qid}")
            seen_qids.add(qid)

            stem = item.get("stem")
            if not isinstance(stem, str) or not stem.strip():
                raise ValueError(f"题目 {qid} 的 stem 不能为空")

            qtype = item.get("qtype", Q_SINGLE)
            if qtype not in VALID_QTYPES:
                raise ValueError(
                    f"题目 {qid} 的 qtype={qtype!r} 非法，必须是 {sorted(VALID_QTYPES)} 之一"
                )

            options = item.get("options")
            accept = item.get("accept", [])
            if not isinstance(accept, list):
                raise ValueError(f"题目 {qid} 的 accept 必须是数组")

            if qtype == Q_FILL:
                if options not in ([], None):
                    raise ValueError(f"题目 {qid} 是 fill，options 必须为空数组")
                options = []
                accept_items: list[str] = []
                for raw in accept:
                    if not isinstance(raw, str) or not raw.strip():
                        raise ValueError(f"题目 {qid} 的 accept 元素必须是非空字符串")
                    if len(raw) > ANSWER_MAX_CHARS:
                        raise ValueError(
                            f"题目 {qid} 的 accept 元素超过 {ANSWER_MAX_CHARS} 字符: {raw!r}"
                        )
                    accept_items.append(raw.strip())
                accept_items = list(dict.fromkeys(accept_items))
                if not 1 <= len(accept_items) <= FILL_MAX_ACCEPTS:
                    raise ValueError(f"题目 {qid} 的 accept 必须是 1~{FILL_MAX_ACCEPTS} 条")
                correct = item.get("correct")
                if not isinstance(correct, str) or correct != accept_items[0]:
                    raise ValueError(f"题目 {qid} 是 fill，correct 必须等于 accept[0]={accept_items[0]!r}")
                keys: tuple[str, ...] = ()
            else:
                if accept:
                    raise ValueError(f"题目 {qid} 是 {qtype}，accept 必须为空")
                if not isinstance(options, list) or not 2 <= len(options) <= 4:
                    raise ValueError(f"题目 {qid} 的 options 必须是 2~4 个元素的数组")
                keys = tuple(chr(ord("A") + i) for i in range(len(options)))
                correct = item.get("correct")
                if qtype == Q_MULTI:
                    if not isinstance(correct, str) or not correct:
                        raise ValueError(f"题目 {qid} 的 correct 必须是逗号分隔的选项键串")
                    picked = [part.strip() for part in correct.split(",") if part.strip()]
                    if not picked:
                        raise ValueError(f"题目 {qid} 的 correct 至少包含一个选项键")
                    bad = [part for part in picked if part not in keys]
                    if bad:
                        raise ValueError(f"题目 {qid} 的 correct 含非法键 {bad}，选项为 {keys}")
                    correct = ",".join(sorted(set(picked)))
                elif correct not in keys:
                    raise ValueError(f"题目 {qid} 的 correct={correct!r} 不在选项 {keys} 内")

            duration_s = item.get("duration_s", 60)
            if isinstance(duration_s, bool) or not isinstance(duration_s, int) or duration_s <= 0:
                raise ValueError(f"题目 {qid} 的 duration_s 必须是正整数，当前为 {duration_s!r}")

            normalized.append(
                {
                    "qid": qid,
                    "qtype": qtype,
                    "stem": stem,
                    "options": list(options),
                    "correct": correct,
                    "accept": accept_items if qtype == Q_FILL else [],
                    "duration_s": duration_s,
                }
            )
        return normalized

    def option_keys(self, qid: str = "") -> tuple[str, ...]:
        """按题取选项键（fill → 空元组）；qid 为空时退回首题/默认 A~D。"""
        question = self._questions.get(qid) if qid else next(iter(self._questions.values()), None)
        if question is None:
            return ("A", "B", "C", "D")
        return question.keys

    def validate_answer(self, qid: str, answer) -> None:
        """按题型校验答案：形状（str/list 与题型不符）→ 1009，内容 → 1007。

        `messages.validate` 只做「str 或 list[str]」的通用形状，拿不到题型；
        题型相关的形状（single/fill 传了 list、multi 传了 str）在文档 R8 中归为
        形状错误 1009，因此在这里先判一次再判语义。
        """
        question = self.get(qid)
        if question.qtype == Q_MULTI:
            if not isinstance(answer, list):
                raise ProtocolError(
                    E_BAD_REQUEST,
                    f"多选题 {qid} 的答案必须是字符串数组，当前为 {type(answer).__name__}",
                )
        elif isinstance(answer, list):
            raise ProtocolError(
                E_BAD_REQUEST,
                f"{question.qtype} 题 {qid} 的答案必须是字符串，当前为数组",
            )

        if question.qtype == Q_SINGLE:
            if not isinstance(answer, str) or answer not in question.keys:
                raise ProtocolError(
                    E_INVALID_ANSWER,
                    f"单选题 {qid} 的答案必须是 {question.keys} 之一，当前为 {answer!r}",
                )
            return
        if question.qtype == Q_MULTI:
            if not 1 <= len(answer) <= MULTI_MAX_ITEMS:
                raise ProtocolError(
                    E_INVALID_ANSWER,
                    f"多选题 {qid} 的答案必须包含 1~{MULTI_MAX_ITEMS} 项，当前 {len(answer)} 项",
                )
            if len(set(answer)) != len(answer):
                raise ProtocolError(E_INVALID_ANSWER, f"多选题 {qid} 的答案含重复选项")
            bad = [key for key in answer if key not in question.keys]
            if bad:
                raise ProtocolError(
                    E_INVALID_ANSWER, f"多选题 {qid} 的答案含非法选项 {bad}，可选 {question.keys}"
                )
            return
        if not isinstance(answer, str):
            raise ProtocolError(
                E_INVALID_ANSWER, f"填空题 {qid} 的答案必须是字符串，当前为 {type(answer).__name__}"
            )
        stripped = answer.strip()
        if not stripped:
            raise ProtocolError(E_INVALID_ANSWER, f"填空题 {qid} 的答案不能为空")
        if len(stripped) > ANSWER_MAX_CHARS:
            raise ProtocolError(
                E_INVALID_ANSWER, f"填空题 {qid} 的答案超过 {ANSWER_MAX_CHARS} 字符"
            )

    def judge(self, qid: str, answer) -> bool:
        """判定答案是否完全正确；调用前应已通过 validate_answer。"""
        question = self.get(qid)
        if question.qtype == Q_SINGLE:
            return isinstance(answer, str) and answer == question.correct
        if question.qtype == Q_MULTI:
            if not isinstance(answer, list):
                return False
            return set(answer) == set(question.correct.split(","))
        return isinstance(answer, str) and normalize_text(answer) in question.accept_norm

    def judge_score(self, qid: str, answer) -> float:
        """按题型给出 0~1 的部分得分；调用前应已通过 validate_answer。

        多选采用「命中项 − 错选项，再除以正确项数」：漏选按比例得分，
        错选扣分，最低 0 分；全对才为 1.0。单选/填空仍为 0 或 1。
        `judge()` 保持「全对才 True」的口径，供收卷/历史回填使用。
        """
        question = self.get(qid)
        if question.qtype != Q_MULTI:
            return 1.0 if self.judge(qid, answer) else 0.0
        if not isinstance(answer, list):
            return 0.0
        correct = set(question.correct.split(","))
        picked = set(answer)
        if not correct:
            return 0.0
        hits = len(picked & correct)
        misses = len(picked - correct)
        return max(0.0, min(1.0, (hits - misses) / len(correct)))

    def get(self, qid: str) -> Question:
        question = self._questions.get(qid)
        if question is None:
            raise ProtocolError(E_UNKNOWN_QID)
        return question

    def start_question(self, qid: str, duration_s: int | None = None) -> Question:
        with self._lock:
            question = self.get(qid)
            if question.state != Q_DRAFT:
                raise ProtocolError(E_Q_NOT_LIVE, f"题目 {qid} 当前状态为 {question.state}，不能重复发题")
            live = self.live_question()
            if live is not None:
                raise ProtocolError(E_Q_NOT_LIVE, f"题目 {live.qid} 仍在进行中，不能同时发题")
            if duration_s is not None:
                if (
                    isinstance(duration_s, bool)
                    or not isinstance(duration_s, int)
                    or not 1 <= duration_s <= 3600
                ):
                    raise ProtocolError(E_BAD_REQUEST, "duration_s 必须是 1~3600 秒的整数")
                # 本次发题时长写回题目：到点收卷/重启恢复都以它为基准
                question.duration_s = duration_s
            question.start()
            self.state = ROOM_ACTIVE
            return question

    def close_question(self, qid: str) -> Question:
        with self._lock:
            question = self.get(qid)
            if question.state != Q_LIVE:
                raise ProtocolError(E_Q_NOT_LIVE, f"题目 {qid} 当前状态为 {question.state}，不能重复收卷")
            question.close()
            self.state = ROOM_IDLE if self._has_draft() else ROOM_CLOSED
            return question

    def close_live_questions(self, require_qid: str = "") -> list[Question]:
        """一次性收掉所有 LIVE 题（批量发题共享截止时间，整批同收）。

        `require_qid` 非空时，「检查该题 LIVE」与「关闭全部 LIVE」在同一把锁内完成：
        并发/重复收卷只有先到者成功，后到者拿到 1004，不会出现「静默成功但没广播」。
        """
        with self._lock:
            if require_qid and not self.is_live(require_qid):
                raise ProtocolError(
                    E_Q_NOT_LIVE, f"题目 {require_qid} 当前不在答题中，无法收卷"
                )
            closed = [question for question in self._questions.values() if question.state == Q_LIVE]
            for question in closed:
                question.close()
            if closed:
                self.state = ROOM_IDLE if self._has_draft() else ROOM_CLOSED
            return closed

    @contextmanager
    def locked(self):
        """把「检查 + 归档 + 重置」等多步操作放进同一临界区（RLock，可重入）。

        不能只靠 `live_question()` 先查后做：检查通过后另一线程可立即发题。
        """
        with self._lock:
            yield

    @contextmanager
    def submit_window(self, qid: str):
        """持锁判定「题目 LIVE 且未过截止」，并把锁一直持有到 with 块结束。

        截止时间用**持锁后**采集的服务器时间判定：调用方在锁外采集的时间戳
        可能因排队等锁而变旧，导致已过截止的提交被判为有效。
        收卷 / 到点收卷与本方法竞争同一把锁，因此只有两种结果：
          1) 收卷先拿到锁 → 本题状态已 CLOSED，提交抛 1004（人工收卷）或 1005（到点收卷）；
          2) 提交先拿到锁 → 判定 + 落库 + 计数全部完成后才轮到收卷。
        不存在「题目已 CLOSED 却读到陈旧 LIVE、把提交记入并回 ACK」的窗口。
        yield `(question, now_ms)`：`now_ms` 为锁内权威时间，调用方用它落库。
        """
        with self._lock:
            now_ms = int(time.time() * 1000)
            question = self.get(qid)
            if question.state != Q_LIVE:
                # 到点定时器会先把题置 CLOSED，若仍先判 state，1005 在常态下永远不可达。
                # 因此非 LIVE 时先看 deadline_ts：已过截止 → 1005，否则（未开始/已收卷）→ 1004。
                if question.deadline_ts is not None and now_ms > question.deadline_ts:
                    raise ProtocolError(E_DEADLINE_PASSED)
                raise ProtocolError(E_Q_NOT_LIVE)
            if question.deadline_ts is not None and now_ms > question.deadline_ts:
                raise ProtocolError(E_DEADLINE_PASSED)
            yield question, now_ms

    def restore_one(
        self,
        qid: str,
        state: str,
        started_at: int | None,
        closed_at: int | None,
        *,
        now_ms: int,
        duration_s: int | None = None,
    ) -> str:
        """启动恢复单题（方案 §2.3.3/§2.3.4），返回 `live`/`expired`/`closed`/`draft`。

        - DB `LIVE` 且 `deadline > now`：恢复 LIVE，保留 started_at/deadline，重挂定时器由调用方负责；
        - DB `LIVE` 但 `deadline <= now`：直接 CLOSED，closed_at=now（过期 LIVE 不在启动瞬间广播）；
        - DB `CLOSED`：置 CLOSED 并回填时间戳；
        - 其余（DRAFT/未知/空）：保持 DRAFT。
        题目内容（stem/options/correct/qtype/accept/duration）只来自 config，不从 DB 覆盖。
        """
        with self._lock:
            question = self.get(qid)
            if state == Q_LIVE:
                started = int(started_at or now_ms)
                # 发题时可能覆盖过时长；DB 的 duration_s 才是本次生效值
                if duration_s is not None and duration_s > 0:
                    question.duration_s = int(duration_s)
                deadline = started + question.duration_s * 1000
                question.started_at = started
                question.deadline_ts = deadline
                if deadline <= now_ms:
                    question.state = Q_CLOSED
                    question.closed_at = int(closed_at or now_ms)
                    return "expired"
                question.state = Q_LIVE
                question.closed_at = None
                return "live"
            if state == Q_CLOSED:
                question.started_at = int(started_at) if started_at else None
                question.deadline_ts = (
                    question.started_at + question.duration_s * 1000 if question.started_at else None
                )
                question.state = Q_CLOSED
                question.closed_at = int(closed_at or now_ms)
                return "closed"
            return "draft"

    def reset_to_draft(self) -> None:
        """房间重置：全部题目回到 DRAFT、房间回 IDLE（当前仅保留给测试/脚本使用）。

        有 LIVE 题时拒绝（1003）：否则会把学生正在作答的题静默丢弃。
        """
        with self._lock:
            live = self.live_question()
            if live is not None:
                raise ProtocolError(
                    E_ROOM_LOCKED, f"题目 {live.qid} 仍在进行中，请先收卷再新建课堂"
                )
            for question in self._questions.values():
                question.state = Q_DRAFT
                question.started_at = None
                question.deadline_ts = None
                question.closed_at = None
            self.state = ROOM_IDLE

    def recompute_state(self) -> str:
        """按题目实际状态重算房间状态（不盲信 `rooms.state`）：LIVE→ACTIVE，有 DRAFT→IDLE，否则 CLOSED。"""
        with self._lock:
            if any(q.state == Q_LIVE for q in self._questions.values()):
                self.state = ROOM_ACTIVE
            elif self._has_draft():
                self.state = ROOM_IDLE
            else:
                self.state = ROOM_CLOSED
            return self.state

    def live_question(self) -> Question | None:
        for question in self._questions.values():
            if question.state == Q_LIVE:
                return question
        return None

    def live_questions(self) -> list[Question]:
        with self._lock:
            return [question for question in self._questions.values() if question.state == Q_LIVE]

    def start_batch(self, qids: list[str], duration_s: int) -> list[Question]:
        """批量发题：全部题同时进入 LIVE，共用一个 deadline（总时长）。"""
        if not qids or len(set(qids)) != len(qids):
            raise ProtocolError(E_BAD_REQUEST, "qids 必须非空且不重复")
        if (
            isinstance(duration_s, bool)
            or not isinstance(duration_s, int)
            or not 1 <= duration_s <= 3600
        ):
            raise ProtocolError(E_BAD_REQUEST, "duration_s 必须是 1~3600 秒的整数")
        with self._lock:
            if self.live_question() is not None:
                raise ProtocolError(E_Q_NOT_LIVE, "已有题目进行中，请先收卷")
            questions = []
            for qid in qids:
                question = self.get(qid)
                if question.state != Q_DRAFT:
                    raise ProtocolError(
                        E_Q_NOT_LIVE, f"题目 {qid} 当前状态为 {question.state}，不能发题"
                    )
                questions.append(question)
            started = int(time.time() * 1000)
            for question in questions:
                # 总时长写入每题，重启恢复时按同一时长判定截止
                question.duration_s = duration_s
                question.state = Q_LIVE
                question.started_at = started
                question.deadline_ts = started + duration_s * 1000
                question.closed_at = None
            self.state = ROOM_ACTIVE
            return questions

    def is_live(self, qid: str) -> bool:
        question = self._questions.get(qid)
        return question is not None and question.state == Q_LIVE

    def _has_draft(self) -> bool:
        return any(q.state == Q_DRAFT for q in self._questions.values())

    def snapshot(self) -> dict:
        with self._lock:
            live = self.live_question()
            return {
                "room_state": self.state,
                "qid": live.qid if live else "",
                "deadline_ts": live.deadline_ts if live else None,
            }

    def all_questions(self) -> list[Question]:
        with self._lock:
            return list(self._questions.values())
