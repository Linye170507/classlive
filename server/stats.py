"""统计聚合：纯内存、持锁计数；(qid, student_id) 是幂等的最小单位。

W4 计票口径（方案 §2.4）：
- single：counts 每个键 +1，total == submitted（人数）；
- multi ：counts 每个被选键 +1（set 去重），total（被选次数合计）> submitted；
- fill  ：counts 为空，写 freq（归一化答案 → 次数），total == Σfreq == 人数。

本模块只负责累加，不再做合法性判断（非法答案由 room.validate_answer 抛 1007）。
"""

from __future__ import annotations

import threading
from collections.abc import Callable

from .room import normalize_text

DEFAULT_OPTIONS = ("A", "B", "C", "D")


class StatsAggregator:
    def __init__(self, keys_provider: Callable[[str], tuple[str, ...]] | None = None):
        self._lock = threading.RLock()
        self._keys_provider = keys_provider or (lambda qid="": DEFAULT_OPTIONS)
        self._submitters: dict[str, set[str]] = {}
        self._counts: dict[str, dict[str, int]] = {}
        self._freq: dict[str, dict[str, int]] = {}
        self._correct: dict[str, int] = {}
        # 部分给分：每人都记 0~1，`avg_score` 用于多选「漏选得部分分」的课堂观察。
        self._score_sum: dict[str, float] = {}

    def _keys(self, qid: str) -> tuple[str, ...]:
        """按题取选项键；fill 返回空元组（→ 走 freq 分支）。"""
        return tuple(self._keys_provider(qid))

    def _ensure(self, qid: str) -> None:
        if qid not in self._submitters:
            self._submitters[qid] = set()
            self._counts[qid] = {key: 0 for key in self._keys(qid)}
            self._freq[qid] = {}
            self._correct[qid] = 0
            self._score_sum[qid] = 0.0

    def _snapshot_locked(self, qid: str) -> dict:
        counts = dict(self._counts[qid])
        freq = dict(self._freq[qid])
        submitted = len(self._submitters[qid])
        return {
            "counts": counts,
            "freq": freq,
            "total": sum(counts.values()) if counts else sum(freq.values()),
            "submitted": submitted,
            "correct_count": self._correct[qid],
            "avg_score": round(self._score_sum[qid] / submitted, 3) if submitted else 0.0,
        }

    def on_submit(
        self,
        qid: str,
        student_id: str,
        answer: str | list[str],
        *,
        is_correct: bool = False,
        score: float | None = None,
    ) -> tuple[bool, dict]:
        """返回 (是否首次计入, 当前计数快照)；同一学号同一题重复提交只计第一次。

        `score` 缺省时退化为 `is_correct`（0/1），保证旧调用方与单选/填空口径不变。
        """
        with self._lock:
            self._ensure(qid)
            if student_id in self._submitters[qid]:
                return False, self._snapshot_locked(qid)
            self._submitters[qid].add(student_id)
            keys = self._keys(qid)
            if keys:  # single / multi
                picks = set(answer) if isinstance(answer, list) else {answer}
                for key in picks:
                    self._counts[qid][key] = self._counts[qid].get(key, 0) + 1
            else:  # fill
                text = normalize_text(answer if isinstance(answer, str) else str(answer))
                self._freq[qid][text] = self._freq[qid].get(text, 0) + 1
            self._correct[qid] += int(bool(is_correct))
            value = float(is_correct) if score is None else float(score)
            self._score_sum[qid] += max(0.0, min(1.0, value))
            return True, self._snapshot_locked(qid)

    def counts(self, qid: str) -> dict:
        with self._lock:
            self._ensure(qid)
            return dict(self._counts[qid])

    def freq(self, qid: str) -> dict:
        with self._lock:
            self._ensure(qid)
            return dict(self._freq[qid])

    def has_submitted(self, qid: str, student_id: str) -> bool:
        with self._lock:
            return student_id in self._submitters.get(qid, set())

    def submitted_count(self, qid: str) -> int:
        with self._lock:
            return len(self._submitters.get(qid, set()))

    def correct_count(self, qid: str) -> int:
        with self._lock:
            return self._correct.get(qid, 0)

    def snapshot(self, qid: str) -> dict:
        with self._lock:
            self._ensure(qid)
            return self._snapshot_locked(qid)

    def refresh_correct(self, qid: str, correct: int) -> None:
        """收卷批量回填后，用 DB 重判结果覆盖内存判对数，保持双权威一致。

        正常收卷时该值与内存累计相同（幂等）；重启恢复「过期 LIVE」且历史行为
        `is_correct IS NULL` 时，`restore()` 按 0 计入，必须在这里对齐。
        """
        with self._lock:
            self._ensure(qid)
            self._correct[qid] = max(0, int(correct))

    def refresh_judgments(self, qid: str, correct: int, score_sum: float) -> None:
        """用 DB 回填结果同时对齐判对数与部分得分总和（收卷路径使用）。"""
        with self._lock:
            self._ensure(qid)
            self._correct[qid] = max(0, int(correct))
            self._score_sum[qid] = max(0.0, float(score_sum))

    def restore(self, qid: str, rows: list[dict]) -> None:
        """启动期一次性重放历史提交；相同 student_id 只计第一次。

        `is_correct IS NULL`（W3 及更早的历史行）按 0 计入，不在启动期重判（方案 §2.3.5）。
        """
        with self._lock:
            self._ensure(qid)
            for row in rows:
                student_id = row["student_id"]
                if student_id in self._submitters[qid]:
                    continue
                self._submitters[qid].add(student_id)
                answer = row["answer"]
                keys = self._keys(qid)
                if keys:
                    picks = set(answer) if isinstance(answer, list) else {answer}
                    for key in picks:
                        self._counts[qid][key] = self._counts[qid].get(key, 0) + 1
                else:
                    text = normalize_text(answer if isinstance(answer, str) else str(answer))
                    self._freq[qid][text] = self._freq[qid].get(text, 0) + 1
                self._correct[qid] += int(row.get("is_correct") or 0)
                value = row.get("score")
                if value is None:
                    value = row.get("is_correct") or 0
                self._score_sum[qid] += max(0.0, min(1.0, float(value)))

    def reset(self, qid: str) -> None:
        with self._lock:
            self._submitters.pop(qid, None)
            self._counts.pop(qid, None)
            self._freq.pop(qid, None)
            self._correct.pop(qid, None)
            self._score_sum.pop(qid, None)
