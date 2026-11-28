"""演示控制面板（C4）：以 teacher 角色观测 + 管理 20 个模拟学生进程。

职责边界：
- **观测**：以 `role=teacher`、`student_id="T02"` JOIN，接收 `STATS` / `Q_STARTED` / `Q_CLOSED`；
  面板只记录"自己收到的回包"与"学生进程自写的 status.json"，不读服务端日志文件。
- **进程管理**：`ProcessManager` 维护 `{student_id: Popen}`，工作目录固定项目根，
  命令 `sys.executable -m clients.sim_student …`；Windows 用 `CREATE_NEW_PROCESS_GROUP`。
- **本地控制文件**：`data/sim/control.json`（`{"seq", "cmd", "targets", "times"}`）原子写；
  每个 sim_student 每 200ms 轮询、`seq` 变化才执行 → 按钮是确定性动作，可重复。

七个按钮（对应 W3 实施方案 §3.3 C4）：
    启动 20 / 全部提交 / 杀 3 个（提交前） / 重连 3 个 / 重复提交演示 / 收卷 / 杀已交 3 个

W3 预期（M3 判据）：
- sim01~17 提交 → submitted 17/20；sim18~20 走 `--submit-policy pending`
  （已选未交，`draft` 落盘），因此「杀掉 → 重连」后由 `--auto-submit-draft` 补交，
  submitted 17 → 20，连续 3 次可复现。
- 「杀已交 3 个（提交后）」杀 sim01~03：它们 `sent` 已计票，重连后 `RESYNC_STATE`
  显示已计票，不重发 SUBMIT → submitted 仍 20，不重复计票。
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import queue
import subprocess
import sys
import threading
import time
import tkinter as tk
import uuid
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if __package__ in (None, ""):  # 允许 python demo/control_panel.py 直接运行
    sys.path.insert(0, str(PROJECT_ROOT))

from clients.net_client import NetClient  # noqa: E402
from clients.sim_worker import DEFAULT_CONTROL, atomic_write_json, read_json  # noqa: E402
from protocol import messages  # noqa: E402

DEFAULT_CONFIG = PROJECT_ROOT / "config.json"
SIM_DIR = PROJECT_ROOT / "data" / "sim"

BG = "#0b1220"
CARD = "#142033"
CARD_ALT = "#1c2c45"
BORDER = "#24395a"
FG = "#e9f1ff"
MUTED = "#93a7c4"
ACCENT = "#4cc9f0"
ACCENT_DARK = "#062a36"
GREEN = "#4ade80"
YELLOW = "#facc15"
RED = "#fb7185"

FONT_UI = ("Microsoft YaHei UI", 12)
FONT_LABEL = ("Microsoft YaHei UI", 13)
FONT_TITLE = ("Microsoft YaHei UI", 20, "bold")
FONT_KPI = ("Consolas", 30, "bold")

TEACHER_ID = "T02"
PENDING_IDS = ("sim18", "sim19", "sim20")
SUBMIT_IDS = tuple(f"sim{i:02d}" for i in range(1, 18))
SUBMITTED_SAMPLE_IDS = ("sim01", "sim02", "sim03")

log = logging.getLogger("classlive.panel")


def load_config(path: str | Path) -> dict:
    with open(path, encoding="utf-8") as fp:
        return json.load(fp)


class ProcessManager:
    """管理 20 个 `sim_student` 子进程；关窗时统一 terminate。"""

    def __init__(self, host: str, port: int, room_id: str):
        self.host = host
        self.port = int(port)
        self.room_id = room_id
        self.procs: dict[str, subprocess.Popen] = {}

    def _spawn_one(self, student_id: str) -> None:
        self.kill([student_id])
        state_dir = SIM_DIR / student_id
        state_dir.mkdir(parents=True, exist_ok=True)
        for stale in ("status.json",):
            try:
                (state_dir / stale).unlink()
            except OSError:
                pass
        log_path = state_dir / "run.log"
        try:
            log_path.write_text("", encoding="utf-8")
        except OSError:
            log_path = None

        cmd = [
            sys.executable,
            "-m",
            "clients.sim_student",
            "--id",
            student_id,
            "--host",
            self.host,
            "--port",
            str(self.port),
            "--room",
            self.room_id,
            "--state-dir",
            str(state_dir),
            "--control-file",
            str(DEFAULT_CONTROL),
            "--heartbeat-s",
            "10",
        ]
        if student_id in PENDING_IDS:
            # W3：draft 落盘，重连后由 --auto-submit-draft 补交（M3 的 17→20 靠它）
            # pending 策略不消费 --submit-after（该参数只对 auto 策略生效），故不传
            cmd += ["--submit-policy", "pending", "--auto-submit-draft"]
        else:
            cmd += ["--submit-policy", "signal"]
        if log_path is not None:
            cmd += ["--log-file", str(log_path)]

        flags = 0
        if os.name == "nt":
            flags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) | getattr(
                subprocess, "CREATE_NO_WINDOW", 0
            )
        self.procs[student_id] = subprocess.Popen(
            cmd,
            cwd=str(PROJECT_ROOT),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=flags,
        )

    def spawn(self, ids) -> list[str]:
        started: list[str] = []
        for student_id in ids:
            try:
                self._spawn_one(student_id)
                started.append(student_id)
            except OSError as exc:
                log.warning("启动 %s 失败: %s", student_id, exc)
        return started

    def kill(self, ids) -> list[str]:
        killed: list[str] = []
        for student_id in ids:
            proc = self.procs.get(student_id)
            if proc is None:
                continue
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    try:
                        proc.wait(timeout=2.0)
                    except subprocess.TimeoutExpired:
                        pass
            killed.append(student_id)
            self.procs.pop(student_id, None)
        return killed

    def terminate_all(self) -> None:
        self.kill(list(self.procs.keys()))

    def alive_count(self) -> int:
        return sum(1 for proc in self.procs.values() if proc.poll() is None)


class ControlWriter:
    """写 `data/sim/control.json`；seq 单调递增。"""

    def __init__(self):
        self.path = DEFAULT_CONTROL
        data = read_json(self.path) or {}
        try:
            self.seq = int(data.get("seq", 0))
        except (TypeError, ValueError):
            self.seq = 0

    def send(self, cmd: str, targets="all", times: int = 1) -> int:
        self.seq += 1
        atomic_write_json(
            self.path,
            {"seq": self.seq, "cmd": cmd, "targets": targets, "times": int(times)},
        )
        return self.seq


class ControlPanel:
    MAX_EVENTS = 30

    def __init__(self, root: tk.Tk, config: dict):
        self.root = root
        self.config = config
        server_cfg = config["server"]
        room_cfg = config["room"]
        self.host = server_cfg.get("host", "127.0.0.1")
        self.port = int(server_cfg.get("port", 9000))
        self.room_id = room_cfg["room_id"]

        self.events: queue.Queue = queue.Queue()
        self.client = NetClient(
            self.host,
            self.port,
            self.room_id,
            heartbeat_s=int(config.get("timing", {}).get("heartbeat_interval_s", 10)),
            on_message=lambda msg: self.events.put(("msg", msg)),
            on_state=lambda event, detail: self.events.put(("state", (event, detail))),
        )
        # R13：启用教师凭证（config.teacher.token 非空）后，观测面板也必须带同一 token，否则 1002。
        self.join_token = str((config.get("teacher") or {}).get("token") or "").strip() or uuid.uuid4().hex
        self.pm = ProcessManager(self.host, self.port, self.room_id)
        self.control = ControlWriter()

        self.online = 0
        self.submitted = 0
        self.total = 0
        self.current_qid = ""
        self.batch_qids: list[str] = []
        self.question_closed = True
        self.correct = ""
        self._last_stats = (-1, -1)
        self._last_dedup = 0
        self._last_resubmit = 0
        self._status_cache: dict[str, dict] = {}
        self._pending_rejoin: set[str] = set()
        self._last_killed: tuple[str, ...] = PENDING_IDS
        self._event_count = 0

        self._build_ui()
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self.root.after(120, self._connect_async)
        self.root.after(100, self._poll_events)
        self.root.after(800, self._poll_status)

    # ------------------------------------------------------------------ UI
    def _build_ui(self) -> None:
        self.root.title("ClassLive 演示控制面板")
        self.root.configure(bg=BG)
        # 按屏幕可用尺寸自适应，避免低分辨率/高 DPI 下底部按钮被裁切
        screen_w = self.root.winfo_screenwidth()
        screen_h = self.root.winfo_screenheight()
        width = min(1180, screen_w - 80)
        height = min(800, screen_h - 80)
        self.root.geometry(f"{width}x{height}")
        self.root.minsize(min(1080, width), min(720, height))

        header = tk.Frame(self.root, bg=BG)
        header.pack(fill="x", padx=24, pady=(20, 8))
        tk.Label(header, text="ClassLive 演示控制面板", bg=BG, fg=FG, font=FONT_TITLE).pack(side="left")
        tk.Label(
            header,
            text=f"房间 {self.room_id} · {TEACHER_ID}（观测教师，只收不发题）",
            bg=BG,
            fg=MUTED,
            font=FONT_UI,
        ).pack(side="left", padx=(14, 0), pady=(5, 0))
        self.status = tk.Label(header, text="未连接", bg=CARD_ALT, fg=MUTED, font=FONT_UI, padx=14, pady=7)
        self.status.pack(side="right")

        kpi = tk.Frame(self.root, bg=BG)
        kpi.pack(fill="x", padx=24, pady=(4, 10))
        self.kpi_online = self._kpi_card(kpi, 0, "在线学生", ACCENT)
        self.kpi_submitted = self._kpi_card(kpi, 1, "已提交 / 在线", FG)
        self.kpi_dedup = self._kpi_card(kpi, 2, "去重命中（SUBMIT_DUP）", YELLOW)
        self.kpi_qid = self._kpi_card(kpi, 3, "当前题目", GREEN)

        body = tk.Frame(self.root, bg=BG)
        body.pack(fill="both", expand=True, padx=24, pady=(0, 8))
        body.grid_columnconfigure(0, weight=3, uniform="cols")
        body.grid_columnconfigure(1, weight=2, uniform="cols")
        body.grid_rowconfigure(0, weight=1)

        actions_card = tk.Frame(body, bg=CARD, highlightbackground=BORDER, highlightthickness=1)
        actions_card.grid(row=0, column=0, sticky="nsew", padx=(0, 12))
        tk.Label(actions_card, text="演示动作", bg=CARD, fg=FG, font=FONT_LABEL).grid(
            row=0, column=0, columnspan=3, sticky="w", padx=18, pady=(16, 4)
        )
        tk.Label(
            actions_card,
            text="按顺序点：启动 20 → 发题（老师端）→ 全部提交 → 杀掉 3 → 重连 3（补交到 20）→ 重复提交 → 收卷；"
            "「杀已交 3 个」用于验证重连不重复计票",
            bg=CARD,
            fg=MUTED,
            font=("Microsoft YaHei UI", 11),
            anchor="w",
        ).grid(row=1, column=0, columnspan=3, sticky="w", padx=18, pady=(0, 12))

        self._action_button(actions_card, 0, 0, "启动 20 个学生", "sim01~sim20；sim18~20 已选未交（草稿落盘）",
                            self._start_students, primary=True)
        self._action_button(actions_card, 0, 1, "全部提交", "sim01~sim17 立即提交",
                            self._submit_all)
        self._action_button(actions_card, 0, 2, "杀掉 3 个（提交前）", "硬杀 sim18~sim20，模拟崩溃",
                            self._kill_three)
        self._action_button(actions_card, 1, 0, "重连 3 个", "同 token 重启上次杀掉的 3 个并补交",
                            self._revive_three)
        self._action_button(actions_card, 1, 1, "重复提交演示", "先「全部提交」；sim01 再发 2 次只计首次",
                            self._demo_dup)
        self._action_button(actions_card, 1, 2, "收卷", "面板以 teacher 身份发 Q_CLOSE",
                            self._close_question)
        self._action_button(actions_card, 2, 0, "杀已交 3 个（提交后）",
                            "硬杀 sim01~03，验证重连不重复计票（M3-B）", self._kill_submitted)

        for col in range(3):
            actions_card.grid_columnconfigure(col, weight=1, uniform="acts")

        log_card = tk.Frame(body, bg=CARD, highlightbackground=BORDER, highlightthickness=1)
        log_card.grid(row=0, column=1, sticky="nsew")
        log_header = tk.Frame(log_card, bg=CARD)
        log_header.pack(fill="x", padx=16, pady=(14, 6))
        tk.Label(log_header, text="事件（最近 30 条）", bg=CARD, fg=FG, font=FONT_LABEL).pack(side="left")
        self.event_count_label = tk.Label(log_header, text="0", bg=CARD, fg=MUTED, font=FONT_UI)
        self.event_count_label.pack(side="right")

        self.log_text = tk.Text(
            log_card,
            bg="#0d1728",
            fg=FG,
            insertbackground=FG,
            relief="flat",
            font=("Consolas", 11),
            wrap="word",
            padx=12,
            pady=10,
            state="disabled",
        )
        self.log_text.pack(fill="both", expand=True, padx=14, pady=(0, 14))
        self.log_text.tag_configure("info", foreground=MUTED)
        self.log_text.tag_configure("ok", foreground=GREEN)
        self.log_text.tag_configure("warn", foreground=YELLOW)
        self.log_text.tag_configure("bad", foreground=RED)

        footer = tk.Frame(self.root, bg=BG)
        footer.pack(fill="x", padx=24, pady=(0, 18))
        self.hint = tk.Label(
            footer,
            text="提示：先启动服务端与老师端；面板只观测，不改任何协议字段。",
            bg=BG,
            fg=MUTED,
            font=FONT_UI,
            anchor="w",
        )
        self.hint.pack(side="left")
        tk.Button(
            footer,
            text="重连服务端",
            command=self._connect_async,
            bg=CARD_ALT,
            fg=FG,
            activebackground="#2b4264",
            activeforeground=FG,
            relief="flat",
            font=FONT_UI,
            padx=14,
            pady=6,
            cursor="hand2",
        ).pack(side="right")

        self._log("面板已就绪：等待连接服务端", "info")

    def _kpi_card(self, parent: tk.Frame, column: int, title: str, value_fg: str) -> tk.Label:
        card = tk.Frame(parent, bg=CARD, highlightbackground=BORDER, highlightthickness=1)
        card.grid(row=0, column=column, sticky="nsew", padx=(0 if column == 0 else 10, 0))
        parent.grid_columnconfigure(column, weight=1, uniform="kpi")
        tk.Label(card, text=title, bg=CARD, fg=MUTED, font=FONT_UI).pack(anchor="w", padx=16, pady=(12, 0))
        value = tk.Label(card, text="0", bg=CARD, fg=value_fg, font=FONT_KPI)
        value.pack(anchor="w", padx=14, pady=(0, 10))
        return value

    def _action_button(self, parent: tk.Frame, row: int, column: int, title: str, desc: str,
                       command, primary: bool = False) -> None:
        wrapper = tk.Frame(parent, bg=CARD)
        wrapper.grid(row=row + 2, column=column, sticky="nsew", padx=(18 if column == 0 else 8, 10),
                     pady=(0, 14))
        button = tk.Button(
            wrapper,
            text=title,
            command=command,
            bg=ACCENT if primary else CARD_ALT,
            fg=ACCENT_DARK if primary else FG,
            activebackground="#7adcf7" if primary else "#2b4264",
            activeforeground=ACCENT_DARK if primary else FG,
            relief="flat",
            font=FONT_LABEL,
            padx=12,
            pady=10,
            cursor="hand2",
            anchor="center",
        )
        button.pack(fill="x")
        label = tk.Label(
            wrapper,
            text=desc,
            bg=CARD,
            fg=MUTED,
            font=("Microsoft YaHei UI", 10),
            wraplength=200,
            justify="left",
            anchor="w",
        )
        label.pack(fill="x", pady=(5, 0))

    # ------------------------------------------------------------------ 事件
    def _log(self, text: str, tag: str = "info") -> None:
        self._event_count += 1
        self.event_count_label.configure(text=str(self._event_count))
        self.log_text.configure(state="normal")
        self.log_text.insert("end", f"{time.strftime('%H:%M:%S')}  {text}\n", tag)
        lines = int(self.log_text.index("end-1c").split(".")[0])
        if lines > self.MAX_EVENTS:
            self.log_text.delete("1.0", f"{lines - self.MAX_EVENTS + 1}.0")
        self.log_text.configure(state="disabled")
        self.log_text.see("end")

    # ------------------------------------------------------------------ 网络
    def _connect_async(self) -> None:
        if self.client.is_connected:
            self._set_status("已连接", GREEN, ACCENT_DARK)
            return
        self._set_status("正在连接服务端…", YELLOW, "#3a2f07")
        threading.Thread(target=self._do_connect, name="panel-connect", daemon=True).start()

    def _do_connect(self) -> None:
        if self.client.connect():
            self.client.join(TEACHER_ID, "演示面板", messages.ROLE_TEACHER, token=self.join_token)

    def _poll_events(self) -> None:
        while True:
            try:
                kind, payload = self.events.get_nowait()
            except queue.Empty:
                break
            if kind == "msg":
                self._handle_message(payload)
            else:
                self._handle_state(*payload)
        self.root.after(100, self._poll_events)

    def _handle_state(self, event: str, detail: str) -> None:
        if event == "connect_failed":
            self._set_status("连接失败：请先启动服务端", RED, "#3d1220")
            self._log("连接失败：请先启动服务端 python -m server.main", "bad")
        elif event == "connected":
            self._set_status("正在加入房间…", YELLOW, "#3a2f07")
        elif event == "disconnected":
            self._set_status("连接断开，自动重连中…", YELLOW, "#3a2f07")
            self._log("连接断开，自动重连中…", "warn")
        elif event == "reconnected":
            self._set_status("重连成功", GREEN, ACCENT_DARK)
            self._log("重连成功（T02 会话已认领）", "ok")
        elif event == "reconnect_failed":
            self._set_status("重连失败", RED, "#3d1220")
            self._log("重连失败，请检查服务端", "bad")

    def _handle_message(self, msg: dict) -> None:
        msg_type = msg["type"]
        if msg_type == messages.WELCOME:
            self._set_status(f"已加入 · session {str(msg.get('session_id', ''))[:8]}", GREEN, ACCENT_DARK)
            self._log(f"面板以 teacher 加入房间（online={self.online}）", "ok")
        elif msg_type == messages.Q_STARTED:
            self.question_closed = False
            self.correct = ""
            self.batch_qids = []
            self.current_qid = msg["qid"]
            self.kpi_qid.configure(text=msg["qid"], fg=ACCENT)
            self._log(f"Q_STARTED {msg['qid']} · 选项 {len(msg['options'])} 个 · 开始答题", "warn")
        elif msg_type == messages.BATCH_STARTED:
            self._on_batch_started(msg)
        elif msg_type == messages.STATS:
            self._on_stats(msg)
        elif msg_type == messages.Q_CLOSED:
            self._on_q_closed(msg)
        elif msg_type == messages.ERROR:
            self._log(f"服务端错误 [{msg['code']}] {msg['msg']}", "bad")
        log.info("收到 %s", msg_type)

    def _on_batch_started(self, msg: dict) -> None:
        """批量发题：记录整批 qid，收卷时按「整批结束」处理（服务端语义）。"""
        qids = [str(qid) for qid in msg.get("qids") or []]
        if not qids:
            self._log("BATCH_STARTED 未携带 qids，已忽略", "bad")
            return
        self.batch_qids = qids
        self.question_closed = False
        self.correct = ""
        self.current_qid = qids[0]
        self.kpi_qid.configure(text=f"批量 {len(qids)} 题", fg=ACCENT)
        self._log(
            f"BATCH_STARTED {len(qids)} 题：{', '.join(qids)} · 开始答题（共用倒计时）",
            "warn",
        )

    def _on_stats(self, msg: dict) -> None:
        self.online = int(msg["online"])
        self.submitted = int(msg["submitted"])
        self.total = int(msg["total"])
        self.kpi_online.configure(text=str(self.online))
        self.kpi_submitted.configure(text=f"{self.submitted} / {self.online}")
        if (self.online, self.submitted) != self._last_stats:
            self._last_stats = (self.online, self.submitted)
            self._log(f"STATS 在线={self.online} 已提交={self.submitted} / 应提交={self.total}", "info")
        if msg.get("qid") and not self.current_qid:
            self.current_qid = msg["qid"]
            self.kpi_qid.configure(text=msg["qid"], fg=ACCENT)

    def _on_q_closed(self, msg: dict) -> None:
        self.question_closed = True
        self.current_qid = msg["qid"]
        self.correct = msg["correct"]
        final = msg["final_counts"]
        # K1：final_counts 是「选项被选次数合计」，多选题一人可选多个键（total 可大于人数），
        # 不能用它反推提交人数——人数只以 STATS.submitted 为准（随后的 STATS 会刷新）。
        picks = sum(int(v) for v in final.values())
        if msg["qid"] in self.batch_qids:
            self.batch_qids.remove(msg["qid"])
        if self.batch_qids:
            self.kpi_qid.configure(text=f"批量剩余 {len(self.batch_qids)} 题", fg=YELLOW)
        else:
            self.kpi_qid.configure(text=f"{msg['qid']} · 已收卷", fg=GREEN)
        self.kpi_submitted.configure(text=f"{self.submitted} / {self.online}")
        self._log(
            f"Q_CLOSED {msg['qid']} · 正确答案 {self.correct} · 被选次数合计 {picks} · final_counts={final}",
            "ok",
        )

    # ------------------------------------------------------------------ 状态轮询
    def _poll_status(self) -> None:
        dedup = 0
        resubmit = 0
        for student_id, proc in list(self.pm.procs.items()):
            if proc.poll() is not None:
                self._log(f"{student_id} 进程已退出（在线数由服务端 STATS 决定）", "warn")
                self.pm.procs.pop(student_id, None)
                self._status_cache.pop(student_id, None)
                self._pending_rejoin.discard(student_id)
                continue
            data = read_json(SIM_DIR / student_id / "status.json")
            if not data:
                continue
            dedup += int(data.get("dup", 0))
            resubmit += int(data.get("resubmit", 0))
            previous = self._status_cache.get(student_id, {})
            current_session = str(data.get("session_id", "") or "")
            if student_id in self._pending_rejoin:
                old_session = str(previous.get("session_id", "") or "")
                if current_session:
                    if old_session and current_session == old_session:
                        self._log(f"{student_id} 重连认领旧会话 {current_session[:8]}", "ok")
                    else:
                        self._log(
                            f"{student_id} 换新会话 {current_session[:8]}（旧会话已过期）", "warn"
                        )
                    self._pending_rejoin.discard(student_id)
            elif data.get("joined") and not previous.get("joined"):
                self._log(
                    f"{student_id} 已加入（session {current_session[:8]}）",
                    "ok",
                )
            elif current_session and previous.get("session_id") not in ("", None) \
                    and current_session != str(previous.get("session_id")):
                self._log(f"{student_id} 换新会话 {current_session[:8]}", "warn")
            self._status_cache[student_id] = data

        self.kpi_dedup.configure(text=str(dedup))
        if dedup != self._last_dedup:
            self._last_dedup = dedup
        if resubmit != self._last_resubmit:
            delta = resubmit - self._last_resubmit
            if delta > 0:
                self._log(f"补交成功 +{delta}（累计 {resubmit} 条）", "ok")
            self._last_resubmit = resubmit
        self.root.after(800, self._poll_status)

    # ------------------------------------------------------------------ 动作
    def _start_students(self) -> None:
        ids = [f"sim{i:02d}" for i in range(1, 21)]
        started = self.pm.spawn(ids)
        self._last_killed = PENDING_IDS
        self._log(f"启动 {len(started)} 个学生进程（sim18~20 已选未交，草稿已落盘）", "ok")
        self.hint.configure(text="等待 20 条 JOIN；确认在线数到 20 后，去老师端发题。")

    def _submit_all(self) -> None:
        if not self.pm.procs:
            self._log("尚未启动学生进程，请先点「启动 20 个学生」", "bad")
            return
        seq = self.control.send("submit", targets=list(SUBMIT_IDS), times=1)
        self._log(f"control.json seq={seq} → sim01~sim17 提交", "warn")
        self.hint.configure(text="预期 submitted 17 / 20（sim18~20 草稿未交，重连后补交到 20）。")

    def _kill_three(self) -> None:
        self._last_killed = PENDING_IDS
        killed = self.pm.kill(list(PENDING_IDS))
        self._log(f"硬杀 {len(killed)} 个进程：{', '.join(killed) or '无'}", "bad")
        self.hint.configure(text="在线数应 20 → 17；会话保留 60s，点「重连 3 个」后 submitted 应补交到 20。")

    def _revive_three(self) -> None:
        ids = list(self._last_killed)
        started = self.pm.spawn(ids)
        self._pending_rejoin.update(started)
        self._log(f"同 token 重启 {len(started)} 个进程：{', '.join(started) or '无'}", "ok")
        if set(ids) == set(PENDING_IDS):
            self.hint.configure(text="预期在线回到 20、submitted 17 → 20（补交 3 条）。")
        else:
            self.hint.configure(text="预期在线回到 20、submitted 仍 20（已计票，不重复补交）。")

    def _kill_submitted(self) -> None:
        self._last_killed = SUBMITTED_SAMPLE_IDS
        killed = self.pm.kill(list(SUBMITTED_SAMPLE_IDS))
        self._log(
            f"硬杀已提交 {len(killed)} 个：{', '.join(killed) or '无'}（验证重连不重复计票）", "bad"
        )
        self.hint.configure(text="在线应 20 → 17；点「重连 3 个」后 submitted 仍 20（不重复计票）。")

    def _demo_dup(self) -> None:
        if not self.pm.procs:
            self._log("尚未启动学生进程，无法演示重复提交", "bad")
            return
        data = read_json(SIM_DIR / "sim01" / "status.json") or {}
        if int(data.get("ack", 0)) < 1:
            self._log(
                "sim01 尚未提交过：本次第 1 条为 ACK、第 2 条才 DUP（提交数会 +1）；"
                "按演示顺序先点「全部提交」，才会出现 2 条 SUBMIT_DUP",
                "warn",
            )
        seq = self.control.send("dup", targets=["sim01"], times=2)
        self._log(
            f"control.json seq={seq} → sim01 连发 2 次（已提交过则 2 条 SUBMIT_DUP）",
            "warn",
        )
        self.hint.configure(text="预期提交数不变；去重命中 +2。")

    def _close_question(self) -> None:
        targets = list(self.batch_qids)
        if not targets:
            if not self.current_qid:
                self._log("当前没有进行中的题目：请先在老师端发题", "bad")
                return
            if self.question_closed:
                # 已收卷后再点：不重复发 Q_CLOSE（否则只会拿回 1004 红字）
                self._log("本题已收卷，无需重复操作", "warn")
                self.hint.configure(text="本题已收卷，无需重复操作；等老师发下一题。")
                return
            targets = [self.current_qid]
        qid = targets[0]
        if not self.client.send(messages.make(messages.Q_CLOSE, self.room_id, qid=qid)):
            self._log("Q_CLOSE 发送失败：连接已断开", "bad")
            return
        if len(targets) > 1:
            self._log(
                f"已发送 Q_CLOSE {qid}（批量 {len(targets)} 题：服务端整批结束，将逐题回 Q_CLOSED）",
                "warn",
            )
        else:
            self._log(f"已发送 Q_CLOSE {qid}", "warn")

    # ------------------------------------------------------------------ 通用
    def _set_status(self, text: str, fg: str, bg: str) -> None:
        self.status.configure(text=text, fg=fg, bg=bg)

    def _on_close(self) -> None:
        try:
            self.pm.terminate_all()
        finally:
            self.client.close()
            self.root.destroy()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ClassLive 演示控制面板")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    config = load_config(args.config)
    root = tk.Tk()
    ControlPanel(root, config)
    root.mainloop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
