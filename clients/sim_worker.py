"""单学生模拟逻辑（C3）：被 `clients/sim_student.py`（单进程 CLI）与 `clients/simulator.py`（多进程）复用。

职责：
- 一条 TCP 连接、一次 JOIN、按时 PING；
- 答案策略：`--answer A` / `--answer A,C` / `--answer 文本` 固定，或 `random` 按题型随机
  （single 随机单键、multi 随机 1~2 键、fill 从内置文本库取一条）；
- 提交策略：
    `auto`   收到题目后延迟提交；
    `signal` 等 control.json；
    `pending` 只落产物 `pending.json`（state=draft），重连后按 `--auto-submit-draft` 决定是否补交；
    `none`   从不上交；
- 统计 `SUBMIT_ACK` / `SUBMIT_DUP` / `ERROR` 次数并写 `status.json`（供演示面板汇总，避免面板读服务端日志）；
- `token.json` / `pending.json` 持久化：同一 `--state-dir` 重启后同 token 可认领旧 `session_id`，
  未确认的提交意图可在 `RESYNC_STATE` 后自动补交（W3 / 协议 R9）。

本地控制文件协议（面板 → 学生进程，W2 定稿，见实施方案 §8.2）：

    {"seq": 12, "cmd": "submit|dup|reset", "targets": "all" | ["sim01", ...], "times": 3}

`seq` 变化才执行；进程启动时以当前 `seq` 为基线，避免重启后执行陈旧命令。
"""

from __future__ import annotations

import json
import os
import random
import socket
import sys
import tempfile
import time
import uuid
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if __package__ in (None, ""):  # 允许 python clients/sim_worker.py 直接运行
    sys.path.insert(0, str(PROJECT_ROOT))

from protocol import framing, messages  # noqa: E402
from protocol.errors import IncompleteFrame, ProtocolError  # noqa: E402

from clients.pending import GIVE_UP_ATTEMPTS, PendingStore, flush_decision, flush_delay  # noqa: E402

RECV_CHUNK = 4096
DEFAULT_CONTROL = PROJECT_ROOT / "data" / "sim" / "control.json"
# 填空题的随机文本库：服务端不下发 accept（防泄题），sim 只能给「形似答案」的文本
FILL_SAMPLES = ("TCP", "UDP", "HTTP", "DNS", "三次握手", "不知道")


def parse_fixed_answer(answer: str) -> str | list[str] | None:
    """`A` → 'A'；`A,C` / `C,A` → ['A','C']；其余文本原样保留；`random`/空 → None。"""
    text = str(answer or "").strip()
    if not text or text == "random":
        return None
    parts = [part.strip() for part in text.split(",") if part.strip()]
    if len(parts) > 1 and all(len(part) == 1 and part.isalpha() for part in parts):
        return sorted(dict.fromkeys(part.upper() for part in parts))
    return text


def atomic_write_json(path: str | Path, data: dict) -> None:
    """临时文件 + os.replace 原子替换，避免面板读到半个 JSON。"""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=f"{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fp:
            json.dump(data, fp, ensure_ascii=False)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def read_json(path: str | Path) -> dict | None:
    try:
        with open(path, encoding="utf-8") as fp:
            data = json.load(fp)
        return data if isinstance(data, dict) else None
    except (OSError, json.JSONDecodeError):
        return None


class SimStudent:
    """单个模拟学生。`run()` 返回 {"ok": bool, "session_id": str, "detail": str}。"""

    def __init__(
        self,
        student_id: str,
        host: str,
        port: int,
        room_id: str,
        *,
        answer: str = "random",
        submit_policy: str = "auto",
        submit_after: float = 0.0,
        heartbeat_s: float = 10.0,
        hold_s: float | None = None,
        state_dir: str | Path | None = None,
        control_path: str | Path = DEFAULT_CONTROL,
        poll_s: float = 0.2,
        nickname: str | None = None,
        log_file: str | Path | None = None,
        auto_submit_draft: bool = False,
        verbose: bool = False,
        on_join=None,
    ):
        if submit_policy not in {"auto", "signal", "pending", "none"}:
            raise ValueError(f"未知提交策略 {submit_policy!r}")

        self.student_id = student_id
        self.host = host
        self.port = int(port)
        self.room_id = room_id
        self.answer = parse_fixed_answer(answer) or "random"
        self.submit_policy = submit_policy
        self.submit_after = max(0.0, float(submit_after))
        self.heartbeat_s = max(1.0, float(heartbeat_s))
        self.hold_s = hold_s
        self.poll_s = max(0.05, float(poll_s))
        self.nickname = nickname or f"模拟学生{student_id}"
        self.verbose = verbose
        self.on_join = on_join
        self.control_path = Path(control_path)

        self.state_dir = Path(state_dir) if state_dir else None
        self.auto_submit_draft = bool(auto_submit_draft)
        self._write_failures = 0
        if self.state_dir is not None:
            try:
                self.state_dir.mkdir(parents=True, exist_ok=True)
            except OSError as exc:
                # G10：本地目录不可写时降级为纯内存态，不能因此让整个模拟学生退出
                print(f"[{student_id}] WARN state_dir 不可写（{exc}），本次不落盘", file=sys.stderr)
                self.state_dir = None
        # PendingStore 的 root 是 `<state_dir>/../`，文件落在 data/sim/<id>/pending.json
        self.pending = (
            PendingStore(self.state_dir.parent, student_id) if self.state_dir is not None else None
        )

        self._log_fp = open(log_file, "a", encoding="utf-8") if log_file else None
        self._sock: socket.socket | None = None
        self._buf = b""
        self.token = self._load_or_create_token()

        self.session_id = ""
        self.joined = False
        self.closed_by_server = False
        self.current_qid = ""
        self.options: list[str] = []
        self.qtype = messages.Q_SINGLE
        self.selected: str | list[str] = ""
        self.submitted = False
        self.question_closed = True
        self.ack_count = 0
        self.dup_count = 0
        self.error_count = 0
        self.last_error = 0
        self.resubmit_count = 0
        self.flush_result = ""
        self._submit_at: float | None = None

        self._control_seq = self._initial_control_seq()
        self._stop = False

    # ------------------------------------------------------------------ 状态文件
    def _load_or_create_token(self) -> str:
        if self.state_dir is None:
            return uuid.uuid4().hex
        path = self.state_dir / "token.json"
        data = read_json(path)
        if data and data.get("student_id") == self.student_id and data.get("token"):
            return str(data["token"])
        token = uuid.uuid4().hex
        self._safe_write_json(
            path, {"student_id": self.student_id, "token": token, "created_ts": messages.now_ts()}, "token"
        )
        return token

    def _initial_control_seq(self) -> int:
        data = read_json(self.control_path)
        return int(data.get("seq", 0)) if data else 0

    def _load_pending(self) -> dict | None:
        return self.pending.load() if self.pending else None

    def write_status(self) -> None:
        if self.state_dir is None:
            return
        pending = self._load_pending()
        self._safe_write_json(
            self.state_dir / "status.json",
            {
                "student_id": self.student_id,
                "joined": self.joined,
                "session_id": self.session_id,
                "qid": self.current_qid,
                "selected": self.selected,
                "submitted": self.submitted,
                "ack": self.ack_count,
                "dup": self.dup_count,
                "error": self.error_count,
                "last_error": self.last_error,
                "pending": pending is not None,
                "pending_state": str(pending.get("state", "")) if pending else "",
                "resubmit": self.resubmit_count,
                "flush_result": self.flush_result,
                "updated_ts": messages.now_ts(),
            },
            "status",
        )

    # ------------------------------------------------------------------ 输出
    def _emit(self, text: str) -> None:
        line = f"[{self.student_id}] {text}"
        # v1.23：日志写不出去（日志文件被删/磁盘满/管道断裂）绝不能让整个模拟进程崩掉
        try:
            if self._log_fp is not None:
                self._log_fp.write(f"{time.strftime('%H:%M:%S')} {line}\n")
                self._log_fp.flush()
            else:
                print(line, flush=True)
        except (OSError, ValueError):
            if self._log_fp is not None:
                self._log_fp = None

    # ------------------------------------------------------------------ 本地写盘（G10：失败降级）
    def _note_write_failure(self, what: str, exc: BaseException) -> None:
        self._write_failures += 1
        self._emit(f"本地写盘失败（{what}），降级为内存态继续运行: {exc}")

    def _safe_write_json(self, path: str | Path, data: dict, what: str) -> None:
        try:
            atomic_write_json(path, data)
        except OSError as exc:
            self._note_write_failure(what, exc)

    def _safe_pending_save(self, **kwargs) -> None:
        if self.pending is None:
            return
        try:
            self.pending.save(**kwargs)
        except OSError as exc:
            self._note_write_failure(f"pending({kwargs.get('qid', '')})", exc)

    def _safe_record_attempt(self, code: int | None = None) -> int:
        """B7：补交次数落盘失败降级为内存计数，不能中断补交主流程。"""
        if self.pending is None:
            return 0
        try:
            return self.pending.record_attempt(code)
        except OSError as exc:
            self._note_write_failure("record_attempt", exc)
            return 1

    # ------------------------------------------------------------------ 网络
    def _send(self, msg: dict) -> bool:
        if self._sock is None:
            return False
        try:
            self._sock.sendall(framing.encode(msg))
            return True
        except (OSError, ProtocolError):
            return False

    def _join(self) -> None:
        self._send(
            messages.make(
                messages.JOIN,
                self.room_id,
                student_id=self.student_id,
                nickname=self.nickname,
                role=messages.ROLE_STUDENT,
                client_ver="classlive-1.2",
                token=self.token,
            )
        )

    def _pump(self, timeout: float = 0.2) -> bool:
        """收一批帧；返回 False 表示连接已不可用。"""
        if self._sock is None:
            return False
        try:
            chunk = self._sock.recv(RECV_CHUNK)
        except socket.timeout:
            return True
        except OSError as exc:
            self._emit(f"接收失败: {exc}")
            return False
        if not chunk:
            self.closed_by_server = True
            self._emit("服务端关闭连接")
            return False

        self._buf += chunk
        while True:
            try:
                msg, self._buf = framing.decode(self._buf)
            except IncompleteFrame:
                return True
            except ProtocolError as exc:
                self._emit(f"协议错误: {exc}")
                return False
            self._handle(msg)
        return True

    # ------------------------------------------------------------------ 消息处理
    def _handle(self, msg: dict) -> None:
        msg_type = msg.get("type")
        if msg_type == messages.WELCOME:
            self.joined = True
            self.session_id = str(msg.get("session_id", ""))
            self._emit(f"JOIN ok session={self.session_id[:8]}")
            self.write_status()
            if self.on_join is not None:
                try:
                    self.on_join(self.session_id)
                except Exception:
                    pass
            # R9：重连后主动问「这题我交过没有」，qid 带上本地 pending（服务端为空时兜底当前题）
            pending = self._load_pending()
            self._send(
                messages.make(
                    messages.RESYNC,
                    self.room_id,
                    qid=str(pending.get("qid", "")) if pending else "",
                )
            )
        elif msg_type == messages.Q_STARTED:
            self._on_q_started(msg)
        elif msg_type == messages.BATCH_STARTED:
            # v1.23：老师批量发题时，模拟学生以前完全不响应（整批题都答不了）。
            # 这里取批次里第一道未交的题作答，行为与单题一致。
            self._on_batch_started(msg)
        elif msg_type == messages.Q_CLOSED:
            self.question_closed = True
            self._submit_at = None
            self.current_qid = ""
            self.selected = ""
            if self.pending is not None:
                self.pending.clear("q_closed")
            self._emit(f"Q_CLOSED qid={msg.get('qid')} correct={msg.get('correct')}")
            self.write_status()
        elif msg_type == messages.SUBMIT_ACK:
            self.ack_count += 1
            self.submitted = True
            self.current_qid = str(msg.get("qid", self.current_qid))
            self.flush_result = "ack"
            if self.pending is not None:
                self.pending.clear("ack")
            self._emit(f"SUBMIT_ACK qid={msg.get('qid')} seq={msg.get('server_seq')}")
            self.write_status()
        elif msg_type == messages.SUBMIT_DUP:
            self.dup_count += 1
            self.submitted = True
            self.flush_result = "dup"
            if self.pending is not None:
                self.pending.clear("dup")  # 已计过票，视为成功
            self._emit(f"SUBMIT_DUP qid={msg.get('qid')}")
            self.write_status()
        elif msg_type == messages.ERROR:
            self.error_count += 1
            self.last_error = int(msg.get("code", 0))
            self._emit(f"ERROR code={msg.get('code')} msg={msg.get('msg')}")
            if self.last_error in (1004, 1005):
                self.question_closed = True
                self._submit_at = None
            if self.pending is not None:
                if self.last_error in (1004, 1005, 1007):
                    self.pending.clear(f"error_{self.last_error}")
                else:
                    self.pending.note_error(self.last_error)  # 1001/1002/1003 可重试，保留
            self.write_status()
        elif msg_type == messages.RESYNC_STATE:
            self._on_resync_state(msg)
        elif msg_type in (messages.PONG, messages.STATS):
            if self.verbose:
                self._emit(f"{msg_type}")
        else:
            if self.verbose:
                self._emit(f"收到 {msg_type}")

    def _on_q_started(self, msg: dict) -> None:
        qid = str(msg.get("qid", ""))
        self.current_qid = qid
        self.question_closed = False
        self.submitted = False
        self.options = [str(x) for x in msg.get("options") or []]
        self.qtype = str(msg.get("qtype") or messages.Q_SINGLE)
        self._submit_at = None

        # 重连时服务端会补发 Q_STARTED（会重置 submitted/selected）：必须用 pending 回填，
        # 否则已选答案被重新随机、甚至把 sent 降级成 draft。
        pending = self._load_pending()
        restored = False
        if pending is not None and pending.get("qid") == qid:
            answer = pending.get("answer")
            if self._has_answer(answer):
                self.selected = answer  # 多选时保留 list 原形态
                restored = True
        elif pending is not None:
            self.pending.clear("new_question")  # 旧题已结束，保留无意义
        if not restored:
            self.selected = self._choose_answer()

        if self.verbose:
            self._emit(f"Q_STARTED qid={qid} qtype={self.qtype} selected={self.selected} restored={restored}")

        if self.submit_policy == "auto" and not restored:
            self._submit_at = time.monotonic() + self.submit_after
            if self.submit_after <= 0:
                self._do_submit()
        elif self.submit_policy == "pending" and not restored and self.pending is not None:
            # 演示口径「答了不交」：落盘 draft，默认不代交（需 --auto-submit-draft）
            self._safe_pending_save(qid=qid, qtype=self.qtype, answer=self.selected, state="draft")
            self._emit(f"PENDING qid={qid} answer={self.selected}（state=draft）")
        self.write_status()

    def _on_batch_started(self, msg: dict) -> None:
        """批量发题：取批次里第一道未提交的题，按单题流程作答与提交。"""
        questions = [dict(item) for item in msg.get("questions") or []]
        if not questions:
            return
        done = {str(item) for item in msg.get("submitted_qids") or []}
        target = next(
            (item for item in questions if str(item.get("qid")) not in done), questions[-1]
        )
        self._emit(
            f"BATCH_STARTED total={len(questions)} 本题={target.get('qid')} "
            f"已交={len(done)}"
        )
        self._on_q_started(target)

    def _on_resync_state(self, msg: dict) -> None:
        """R9：用服务端快照决定补交 / 已计票 / 保留（不含任何本地时钟比较）。"""
        pending = self._load_pending()
        decision = flush_decision(pending, msg, auto_submit_draft=self.auto_submit_draft)
        self.flush_result = decision
        if self.verbose:
            self._emit(
                f"RESYNC_STATE qid={msg.get('qid')} mine={bool(msg.get('my_submission'))} "
                f"room={msg.get('room_state')} decision={decision}"
            )
        if decision == "wait":
            self.write_status()
            return
        if decision == "landed":
            self.submitted = True
            if self.pending is not None:
                self.pending.clear("resync_landed")
            self._emit("RESYNC 已计票（无需补交）")
            self.write_status()
            return
        if decision == "dead":
            if msg.get("room_state") != "ACTIVE":
                self.question_closed = True
            self.write_status()
            return
        if decision == "give_up":
            self._emit(
                f"PENDING_GIVE_UP qid={pending.get('qid')} attempts={pending.get('attempts')}"
            )
            if self.pending is not None:
                self.pending.clear("give_up")
            self.write_status()
            return
        self._resubmit(pending)

    def _resubmit(self, pending: dict) -> None:
        """抖动 0~300ms 后重发 SUBMIT（复用 nonce）；睡完再确认一次缓存仍在。"""
        time.sleep(flush_delay())
        current = self._load_pending()
        if not current:
            return  # 睡期间已被 ACK/DUP 清掉
        attempts = self._safe_record_attempt()
        qid = str(current.get("qid", ""))
        raw_answer = current.get("answer")
        if not qid or not self._has_answer(raw_answer):
            return
        nonce = str(current.get("nonce", "")) or uuid.uuid4().hex
        qtype = str(current.get("type") or self.qtype)
        if self.pending is not None:
            # draft 补交也转成 sent，便于下次按同一 nonce 追溯
            self._safe_pending_save(
                qid=qid,
                qtype=qtype,
                answer=raw_answer,
                state="sent",
                nonce=nonce,
            )
        self.current_qid = qid
        self.qtype = qtype
        self.selected = raw_answer
        self.question_closed = False
        ok = self._send(
            messages.make(
                messages.SUBMIT,
                self.room_id,
                qid=qid,
                answer=raw_answer,  # W3 恒为 str；W4 多选时原样透传 list
                nonce=nonce,
                local_ts=messages.now_ts(),
            )
        )
        if not ok:
            self.flush_result = "send_failed"
            self.write_status()
            return
        self.resubmit_count += 1
        self.flush_result = "flush"
        self._emit(f"RESUBMIT qid={qid} answer={raw_answer} attempt={attempts}/{GIVE_UP_ATTEMPTS}")
        self.write_status()

    @staticmethod
    def _has_answer(answer) -> bool:
        """str 非空 / list 非空都算「有答案」。"""
        if isinstance(answer, list):
            return bool(answer)
        return isinstance(answer, str) and bool(answer.strip())

    def _choose_answer(self) -> str | list[str]:
        """按题型给出合法答案：优先 `--answer`，否则随机。"""
        if self.qtype == messages.Q_FILL:
            if self.answer != "random" and not isinstance(self.answer, list):
                return str(self.answer).strip()
            return random.choice(FILL_SAMPLES)

        keys = [chr(ord("A") + i) for i in range(len(self.options))]
        if not keys:
            return []

        if self.answer != "random":
            fixed = self.answer
            if isinstance(fixed, list):
                picked = [key for key in fixed if key in keys]
                if picked:
                    return picked
            elif fixed in keys:
                return fixed
            elif str(fixed).upper() in keys:
                return str(fixed).upper()
            # 固定答案与本题选项对不上：退回随机，避免必然触发 1007

        if self.qtype == messages.Q_MULTI:
            count = random.randint(1, min(2, len(keys)))
            return sorted(random.sample(keys, count))
        return random.choice(keys)

    # ------------------------------------------------------------------ 提交
    def _do_submit(self) -> bool:
        if not self.current_qid or self.question_closed or not self._has_answer(self.selected):
            return False
        nonce = uuid.uuid4().hex
        if self.pending is not None:
            existing = self._load_pending()
            if existing and existing.get("qid") == self.current_qid and existing.get("nonce"):
                nonce = str(existing["nonce"])  # 补交复用同一 nonce（协议 R9）
            # 先落盘再发送：即使发送失败或进程被杀，下次重连仍能补交
            self._safe_pending_save(
                qid=self.current_qid,
                qtype=self.qtype,
                answer=self.selected,
                state="sent",
                nonce=nonce,
            )
        ok = self._send(
            messages.make(
                messages.SUBMIT,
                self.room_id,
                qid=self.current_qid,
                answer=self.selected,
                nonce=nonce,
                local_ts=messages.now_ts(),
            )
        )
        if ok and self.verbose:
            self._emit(f"SUBMIT qid={self.current_qid} answer={self.selected}")
        return ok

    # ------------------------------------------------------------------ 控制文件
    def _poll_control(self) -> None:
        data = read_json(self.control_path)
        if not data:
            return
        try:
            seq = int(data.get("seq", 0))
        except (TypeError, ValueError):
            return
        if seq <= self._control_seq:
            return
        self._control_seq = seq

        targets = data.get("targets", "all")
        if targets != "all" and self.student_id not in targets:
            return
        cmd = data.get("cmd", "")
        times = 1
        try:
            times = max(1, int(data.get("times", 1)))
        except (TypeError, ValueError):
            times = 1

        if cmd == "submit":
            self._do_submit()
        elif cmd == "dup":
            # 连发多次同一答案：服务端应只回 1 个 ACK，其余为 SUBMIT_DUP
            for _ in range(times):
                self._do_submit()
                if self._pump(timeout=0.05):
                    continue
                break
        elif cmd == "reset":
            self.ack_count = self.dup_count = self.error_count = 0
            self.last_error = 0
            self._emit("RESET 计数已清零")

    # ------------------------------------------------------------------ 主循环
    def run(self) -> dict:
        result = {"ok": False, "session_id": "", "detail": ""}
        try:
            self._sock = socket.create_connection((self.host, self.port), timeout=3.0)
            self._sock.settimeout(0.2)
        except OSError as exc:
            result["detail"] = f"连接失败: {exc}"
            self._emit(result["detail"])
            return result

        self.write_status()
        self._join()

        join_deadline = time.monotonic() + 5.0
        while not self.joined and time.monotonic() < join_deadline and not self._stop:
            if not self._pump():
                break
        if not self.joined:
            result["detail"] = "5 秒内未收到 WELCOME"
            self._emit(result["detail"])
            return result

        stop_at = None if not self.hold_s else time.monotonic() + float(self.hold_s)
        next_ping = time.monotonic() + self.heartbeat_s
        try:
            while not self._stop:
                now = time.monotonic()
                if stop_at is not None and now >= stop_at:
                    result["detail"] = "到时退出"
                    result["ok"] = True
                    result["session_id"] = self.session_id
                    return result

                if not self._pump():
                    break

                self._poll_control()

                now = time.monotonic()
                if self._submit_at is not None and now >= self._submit_at:
                    self._submit_at = None
                    self._do_submit()

                if now >= next_ping:
                    self._send(messages.make(messages.PING, self.room_id))
                    next_ping = now + self.heartbeat_s

                time.sleep(self.poll_s)
        except OSError as exc:
            # G10：网络/本地 IO 异常按「可降级错误」收尾，不让整个模拟进程抛出退出
            result["detail"] = f"IO 异常退出: {exc}"
            self._emit(result["detail"])
        finally:
            self.close()

        result["ok"] = True
        result["session_id"] = self.session_id
        result["detail"] = "服务端关闭连接"
        return result

    def close(self) -> None:
        self._stop = True
        self.joined = False
        self.write_status()
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass
        if self._log_fp is not None:
            self._log_fp.close()
            self._log_fp = None
