"""老师端大屏：在线人数、倒计时、实时统计 + Canvas 手绘柱状图（M2）。

- 自动连接服务端并以 teacher 角色 JOIN；
- 在线人数 / 提交人数实时刷新；
- 发题（Q_START）与收卷（Q_CLOSE）按钮可用；
- 柱状图：4 个选项柱，按 max(count) 归一，柱顶票数，收卷后正确项变绿并标「正确答案」。
"""

from __future__ import annotations

import argparse
import json
import logging
import queue
import re
import threading
import time
import tkinter as tk
import unicodedata
import uuid
from pathlib import Path
from tkinter import messagebox, simpledialog, ttk

from protocol import messages
from protocol.errors import E_PERSIST_FAILED, E_ROOM_NOT_FOUND

from .net_client import NetClient
from .sim_worker import atomic_write_json, read_json

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = PROJECT_ROOT / "config.json"
# v1.19：上次所在的房间。关闭教师端即退出房间，重开后回到这里。
TEACHER_STATE = PROJECT_ROOT / "data" / "teacher_state.json"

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
FONT_HUGE = ("Consolas", 64, "bold")
FONT_BIG = ("Consolas", 40, "bold")
FONT_MID = ("Consolas", 26, "bold")

# 面向老师的错误文案：先给结论与可执行动作，原始服务端措辞只留在次要提示行
TEACHER_FRIENDLY_ERROR = {
    1001: "房间未找到：请确认服务端已启动且房间号一致",
    1002: "教师身份验证失败：请检查 config.json 的 teacher.token 与服务端是否一致",
    1003: "房间当前不可操作，请稍后重试",
    1004: "该题未开始或已结束，请确认题号后重试",
    1005: "已超过本题截止时间，本次操作未生效",
    1006: "题号不存在，请刷新题目列表后重试",
    1007: "答案不合法，请重新选择",
    1008: "消息过大，请重试",
    1009: "请求内容有误，请重启老师端后重试",
    1010: "当前身份无权执行该操作，请用教师账号登录",
    1011: "服务端状态未持久化：重启后当前进度可能丢失，请检查磁盘/数据库",
    1012: "操作太频繁，请稍后重试",
    1013: "课堂人数已满",
    1014: "当前不能发言：课堂已禁言或答题中",
    1015: "该学生已离线，消息未送达",
}

log = logging.getLogger("classlive.teacher")


def load_config(path: str | Path) -> dict:
    with open(path, encoding="utf-8") as fp:
        return json.load(fp)


def load_last_room() -> str:
    """上次教师所在的房间；文件缺失/损坏/非法一律当作「没有记录」。"""
    data = read_json(TEACHER_STATE) or {}
    room = str(data.get("room_id") or "")
    return room if messages.valid_room_id(room) else ""


def save_last_room(room_id: str) -> None:
    """记住教师当前所在房间：关闭教师端后重开，默认回到这里。"""
    if not room_id or not messages.valid_room_id(room_id):
        return
    try:
        atomic_write_json(TEACHER_STATE, {"room_id": room_id, "saved_ts": messages.now_ts()})
    except Exception:  # noqa: BLE001 - 记住房间失败不影响上课
        log.warning("保存上次房间失败 room=%s", room_id, exc_info=True)


class TeacherApp:
    def __init__(self, root: tk.Tk, config: dict, teacher_id: str | None = None, room_id: str | None = None):
        self.root = root
        self.config = config
        server_cfg = config["server"]
        room_cfg = config["room"]
        teacher_cfg = config.get("teacher") or {}
        self.host = server_cfg.get("host", "127.0.0.1")
        self.port = int(server_cfg.get("port", 9000))
        self.default_room_id = str(room_cfg["room_id"])
        # v1.19：房间优先级 = 命令行 --room > 上次所在的房间 > config.room
        self.room_id = str(room_id or load_last_room() or self.default_room_id)
        # True = 服务端一间房都没有（或上次的房间已被删除）：不 JOIN，直接等教师建房
        self.room_missing = False
        self._no_room_prompted = False
        # 已发出 ROOM_CREATE、还在等服务端回包：此时房间列表推送不应抢先切房间
        self._creating_room = False
        self.room_rows: list[dict] = []      # 大厅/房间下拉框缓存（服务端推送）
        self.questions = config["questions"]
        # 教室账号与凭证：CLI > config.teacher > 兜底 T01；空 token 时沿用本次随机 token
        self.teacher_id = str(teacher_id or teacher_cfg.get("id") or "T01")

        self.events: queue.Queue = queue.Queue()
        self.heartbeat_s = int(config.get("timing", {}).get("heartbeat_interval_s", 10))
        self.client = self._make_client()

        self.current_qid = ""
        self.selected_qid = self.questions[0]["qid"] if self.questions else ""
        self.view_qid = self.selected_qid
        # 当前页面状态：draft（未发题）/ live（答题中）/ closed（已收卷）/ idle（未选择）
        self.view_state = "idle"
        self.remaining_ms = 0
        self.countdown_anchor = 0.0
        self.question_closed = True
        self.join_token = str(teacher_cfg.get("token") or "").strip() or uuid.uuid4().hex
        self.counts = {"A": 0, "B": 0, "C": 0, "D": 0}
        self.correct = ""
        self.qtype = messages.Q_SINGLE
        self.freq: dict[str, int] = {}
        self.wrong_answers: list[dict] = []
        self.answer_students: dict[str, list[dict]] = {}
        # 点击右侧「在线学生 / 已提交」卡片时展示的名单（来自 STATS）
        self.online_students: list[dict] = []
        self.submitted_students: list[dict] = []
        self._hit_areas: list[tuple[float, float, float, float, str]] = []
        self.submitted = 0
        self.online = 0
        self.correct_count = 0
        self._redraw_job: str | None = None
        self._room_prompted = False
        # 批量发题：多题共用总截止时间；点击题目条可在批内切题查看各自统计
        self.batch_qids: list[str] = []
        self.stats_by_qid: dict[str, dict] = {}
        self.closed_by_qid: dict[str, dict] = {}
        self.batch_deadline_mono = 0.0
        # v1.23 聊天：正文只进独立窗口，绝不画在主窗口（本窗口通常投影给全班看）
        self.chat_window: tk.Toplevel | None = None
        self.chat_threads: dict[str, list[dict]] = {}
        self.chat_active = messages.CHAT_SCOPE_ROOM
        self.chat_unread: dict[str, int] = {}
        self.chat_enabled = True
        self.chat_max_chars = messages.CHAT_MAX_CHARS
        self.chat_mute_all = False
        self.chat_muted_ids: set[str] = set()
        self.chat_room_locked = False
        self.chat_send_refs: dict[str, str] = {}

        self._build_ui()
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self.root.after(120, self._connect_async)
        self.root.after(100, self._poll_events)
        self._schedule_redraw(400)

    # ------------------------------------------------------------------ UI
    def _build_ui(self) -> None:
        self.root.title("ClassLive Teacher · 老师端大屏")
        self.root.configure(bg=BG)
        # 按屏幕可用尺寸自适应，避免默认窗口比桌面还高导致底部按钮被挤出屏幕
        screen_w = self.root.winfo_screenwidth()
        screen_h = self.root.winfo_screenheight()
        width = min(1180, screen_w - 80)
        height = min(820, screen_h - 80)
        self.root.geometry(f"{width}x{height}")
        self.root.minsize(min(1000, width), min(660, height))

        header = tk.Frame(self.root, bg=BG)
        header.pack(fill="x", padx=26, pady=(18, 6))
        tk.Label(header, text="ClassLive 课堂实时答题", bg=BG, fg=FG, font=FONT_TITLE).pack(side="left")
        self.status = tk.Label(
            header,
            text="未连接",
            bg=CARD_ALT,
            fg=MUTED,
            font=FONT_UI,
            padx=16,
            pady=8,
        )
        self.status.pack(side="right")
        # v1.23：聊天入口。大屏只显示未读数，正文在独立窗口里，避免私聊被投影出去。
        self.chat_button = tk.Button(
            header,
            text="消息",
            command=self._open_chat_window,
            bg=CARD_ALT,
            fg=FG,
            activebackground=BORDER,
            activeforeground=FG,
            relief="flat",
            font=FONT_UI,
            padx=12,
            pady=5,
            cursor="hand2",
        )
        self.chat_button.pack(side="right", padx=(0, 10))

        # 房间栏：多房间管理（创建/命名、进入、删除自己创建的房间）
        room_bar = tk.Frame(self.root, bg=BG)
        room_bar.pack(fill="x", padx=26, pady=(0, 4))
        tk.Label(room_bar, text="课堂", bg=BG, fg=MUTED, font=FONT_UI).pack(side="left")
        self.room_label = tk.Label(
            room_bar, text=f"房间 {self.room_id}", bg=BG, fg=ACCENT, font=FONT_UI
        )
        self.room_label.pack(side="left", padx=(8, 12))
        self.room_pick = ttk.Combobox(room_bar, state="readonly", width=34, values=[])
        self.room_pick.pack(side="left")
        self.room_pick.bind("<<ComboboxSelected>>", lambda _event: self._enter_picked_room())
        for text, command in (
            ("进入", self._enter_picked_room),
            ("新建房间", self._create_room),
            ("删除当前房间", self._delete_room),
        ):
            tk.Button(
                room_bar,
                text=text,
                command=command,
                bg=CARD_ALT,
                fg=FG,
                activebackground=BORDER,
                activeforeground=FG,
                relief="flat",
                font=FONT_UI,
                padx=10,
                pady=4,
                cursor="hand2",
            ).pack(side="left", padx=(8, 0))

        # 底部操作栏先于正文占位（side=bottom），窗口变矮时正文收缩，
        # 而不是把题目按钮/新建课堂/重连等按钮挤出可视区域。
        footer = tk.Frame(self.root, bg=BG)
        footer.pack(side="bottom", fill="x", padx=26, pady=(6, 14))
        self._build_footer(footer)

        body = tk.Frame(self.root, bg=BG)
        body.pack(fill="both", expand=True, padx=26, pady=(6, 6))
        body.grid_columnconfigure(0, weight=3, uniform="cols")
        body.grid_columnconfigure(1, weight=1, uniform="cols")
        body.grid_rowconfigure(0, weight=1)

        chart_card = tk.Frame(body, bg=CARD, highlightbackground=BORDER, highlightthickness=1)
        chart_card.grid(row=0, column=0, sticky="nsew", padx=(0, 14))
        self._build_chart_card(chart_card)

        side = tk.Frame(body, bg=BG)
        side.grid(row=0, column=1, sticky="nsew")
        side.grid_columnconfigure(0, weight=1)
        side.grid_rowconfigure(0, weight=1)
        side.grid_rowconfigure(1, weight=1)
        side.grid_rowconfigure(2, weight=1)

        self._card_online(side).grid(row=0, column=0, sticky="nsew", pady=(0, 10))
        self._card_submitted(side).grid(row=1, column=0, sticky="nsew", pady=(0, 10))
        self._card_countdown(side).grid(row=2, column=0, sticky="nsew")

    def _build_chart_card(self, parent: tk.Frame) -> None:
        # 用 grid（canvas 行 weight=1）而不是 pack：窗口变矮时优先压缩图表区，
        # 避免底部 A~D 计数卡 / 填空报告被挤出可视区域。
        parent.grid_columnconfigure(0, weight=1)
        parent.grid_rowconfigure(2, weight=1, minsize=90)

        top = tk.Frame(parent, bg=CARD)
        top.grid(row=0, column=0, sticky="ew", padx=22, pady=(18, 0))
        self.chart_title = tk.Label(top, text="本题统计", bg=CARD, fg=FG, font=FONT_LABEL)
        self.chart_title.pack(side="left")
        self.qid_badge = tk.Label(
            top, text="未发题", bg=CARD_ALT, fg=ACCENT, font=("Consolas", 13, "bold"), padx=12, pady=4
        )
        self.qid_badge.pack(side="left", padx=(12, 0))
        self.submitted_label = tk.Label(top, text="submitted 0 / 0", bg=CARD, fg=MUTED, font=FONT_UI)
        self.submitted_label.pack(side="right")
        self.correct_label = tk.Label(top, text="判对 0", bg=CARD, fg=MUTED, font=FONT_UI)
        self.correct_label.pack(side="right", padx=(0, 16))

        self.stem_label = tk.Label(
            parent,
            text="选择题目后点击「发题」，题目会实时广播到所有学生端。",
            bg=CARD,
            fg=MUTED,
            font=FONT_UI,
            justify="left",
            anchor="w",
            wraplength=720,
        )
        self.stem_label.grid(row=1, column=0, sticky="ew", padx=22, pady=(12, 6))
        parent.bind(
            "<Configure>",
            lambda event: self.stem_label.configure(wraplength=max(260, event.width - 48)),
        )

        self.canvas = tk.Canvas(parent, bg=CARD, highlightthickness=0, height=240)
        self.canvas.grid(row=2, column=0, sticky="nsew", padx=18, pady=(4, 6))
        self.canvas.bind("<Configure>", self._on_canvas_configure)
        self.canvas.bind("<Button-1>", self._on_canvas_click)

        # 单选/多选：A~D 计数卡（与填空题报告共用同一行位置，按题型二选一显示）
        counts = tk.Frame(parent, bg=CARD)
        counts.grid(row=3, column=0, sticky="ew", padx=22, pady=(0, 18))
        self.counts_frame = counts
        self.count_cells: dict[str, tk.Frame] = {}
        self.count_labels: dict[str, tk.Label] = {}
        for idx, letter in enumerate(("A", "B", "C", "D")):
            cell = tk.Frame(counts, bg=CARD_ALT, cursor="hand2")
            cell.grid(row=0, column=idx, sticky="nsew", padx=(0 if idx == 0 else 10, 0))
            counts.grid_columnconfigure(idx, weight=1)
            letter_label = tk.Label(
                cell, text=letter, bg=CARD_ALT, fg=ACCENT, font=FONT_MID, cursor="hand2"
            )
            letter_label.pack(pady=(8, 0))
            value = tk.Label(cell, text="0", bg=CARD_ALT, fg=FG, font=FONT_BIG, cursor="hand2")
            value.pack(pady=(0, 8))
            # 点击计数卡即可下钻：谁选择了该选项
            for widget in (cell, letter_label, value):
                widget.bind("<Button-1>", lambda _event, key=letter: self._show_answer_detail(key))
            self.count_cells[letter] = cell
            self.count_labels[letter] = value

        self.fill_report = self._build_fill_report(parent)
        self.fill_report.grid(row=3, column=0, sticky="ew", padx=22, pady=(0, 18))
        self._apply_qtype_layout(self.qtype)

    def _build_fill_report(self, parent: tk.Frame) -> tk.Frame:
        """填空题专用面板：答对/答错人数 + 错答同学及其输入。"""
        panel = tk.Frame(parent, bg=CARD)
        head = tk.Frame(panel, bg=CARD)
        head.pack(fill="x")
        self.fill_correct_label = tk.Label(
            head, text="答对 0 人", bg=CARD, fg=GREEN, font=("Microsoft YaHei UI", 17, "bold")
        )
        self.fill_correct_label.pack(side="left")
        self.fill_wrong_label = tk.Label(
            head, text="答错 0 人 · 已提交 0 人", bg=CARD, fg=MUTED, font=FONT_UI
        )
        self.fill_wrong_label.pack(side="left", padx=(14, 0), pady=(4, 0))

        self.fill_standard_label = tk.Label(
            panel,
            text="",
            bg=CARD,
            fg=MUTED,
            font=("Microsoft YaHei UI", 11),
            anchor="w",
            justify="left",
            wraplength=560,
        )
        self.fill_standard_label.pack(fill="x", pady=(4, 0))
        panel.bind(
            "<Configure>",
            lambda event: self.fill_standard_label.configure(wraplength=max(200, event.width - 8)),
        )

        body = tk.Frame(panel, bg=CARD_ALT)
        body.pack(fill="both", expand=True, pady=(8, 0))
        scrollbar = tk.Scrollbar(
            body,
            orient="vertical",
            width=10,
            bg=CARD_ALT,
            troughcolor=CARD,
            activebackground=BORDER,
            relief="flat",
            borderwidth=0,
            highlightthickness=0,
        )
        scrollbar.pack(side="right", fill="y")
        self.wrong_text = tk.Text(
            body,
            height=4,
            bg=CARD_ALT,
            fg=FG,
            font=FONT_UI,
            relief="flat",
            borderwidth=0,
            wrap="word",
            padx=10,
            pady=6,
            insertwidth=0,
            cursor="arrow",
            yscrollcommand=scrollbar.set,
            highlightthickness=0,
            selectbackground="#2b4264",
        )
        scrollbar.configure(command=self.wrong_text.yview)
        self.wrong_text.pack(side="left", fill="both", expand=True)
        self.wrong_text.tag_configure("who", foreground=ACCENT)
        self.wrong_text.tag_configure("answer", foreground="#fca5a5")
        self.wrong_text.tag_configure("muted", foreground=MUTED)
        self.wrong_text.configure(state="disabled")
        return panel

    def _apply_qtype_layout(self, qtype: str) -> None:
        """填空题隐藏 A~D 计数卡，改为展示答对人数与错答明细。"""
        self.qtype = qtype
        if qtype == messages.Q_FILL:
            self.counts_frame.grid_remove()
            self.fill_report.grid()
        else:
            self.fill_report.grid_remove()
            self.counts_frame.grid()

    def _fill_standard_text(self, qid: str) -> str:
        question = next((item for item in self.questions if item.get("qid") == qid), None)
        accepted = [str(item) for item in (question or {}).get("accept") or [] if str(item)]
        if accepted:
            return " / ".join(accepted)
        return str(self.correct or (question or {}).get("correct") or "")

    @staticmethod
    def _norm_answer(value: str) -> str:
        """与服务端 `room.normalize_text` 同口径：NFKC + 去空白 + casefold。"""
        return re.sub(r"\s+", "", unicodedata.normalize("NFKC", str(value))).casefold()

    def _show_answer_detail(self, key: str) -> None:
        """弹窗列出选择/填写该答案的学生（昵称 + 学号）。"""
        if not self.root.winfo_exists():
            return
        is_fill = self.qtype == messages.Q_FILL
        students = self.answer_students.get(key) or []
        win = tk.Toplevel(self.root)
        win.title("作答学生")
        win.configure(bg=CARD)
        win.transient(self.root)
        win.grab_set()
        win.resizable(False, True)

        body = tk.Frame(win, bg=CARD, padx=22, pady=18)
        body.pack(fill="both", expand=True)
        head = f"答案「{key}」" if is_fill else f"选项 {key}"
        tk.Label(
            body,
            text=f"{head} · {len(students)} 人",
            bg=CARD,
            fg=FG,
            font=FONT_LABEL,
            anchor="w",
            justify="left",
            wraplength=320,
        ).pack(anchor="w")
        tk.Label(
            body,
            text="下列学生选择或填写了该答案",
            bg=CARD,
            fg=MUTED,
            font=("Microsoft YaHei UI", 11),
        ).pack(anchor="w", pady=(4, 10))

        rows = max(3, min(len(students), 12))
        holder = tk.Frame(body, bg=CARD_ALT)
        holder.pack(fill="both", expand=True)
        scrollbar = tk.Scrollbar(
            holder,
            orient="vertical",
            width=10,
            bg=CARD_ALT,
            troughcolor=CARD,
            activebackground=BORDER,
            relief="flat",
            borderwidth=0,
            highlightthickness=0,
        )
        scrollbar.pack(side="right", fill="y")
        listing = tk.Text(
            holder,
            height=rows,
            width=34,
            bg=CARD_ALT,
            fg=FG,
            font=FONT_UI,
            relief="flat",
            borderwidth=0,
            wrap="word",
            padx=10,
            pady=8,
            cursor="arrow",
            yscrollcommand=scrollbar.set,
            highlightthickness=0,
        )
        scrollbar.configure(command=listing.yview)
        listing.pack(side="left", fill="both", expand=True)
        listing.tag_configure("empty", foreground=MUTED)
        if not students:
            listing.insert("end", "暂无学生提交该答案\n", "empty")
        else:
            for member in students:
                nickname = str(member.get("nickname") or "").strip()
                student_id = str(member.get("student_id") or "")
                text_line = f"· {nickname}（{student_id}）" if nickname and student_id else f"· {nickname or student_id}"
                listing.insert("end", text_line + "\n")
        listing.configure(state="disabled")

        tk.Button(
            body,
            text="关闭",
            command=win.destroy,
            bg=CARD_ALT,
            fg=FG,
            activebackground="#2b4264",
            activeforeground=FG,
            relief="flat",
            font=FONT_UI,
            padx=16,
            pady=6,
            cursor="hand2",
        ).pack(anchor="e", pady=(12, 0))
        win.bind("<Escape>", lambda _event: win.destroy())

        win.update_idletasks()
        width = 400
        height = win.winfo_reqheight()
        x = self.root.winfo_rootx() + max(0, (self.root.winfo_width() - width) // 2)
        y = self.root.winfo_rooty() + max(0, (self.root.winfo_height() - height) // 2)
        win.geometry(f"{width}x{height}+{x}+{y}")

    def _render_fill_report(self, qid: str = "", *, preview: bool = False) -> None:
        qid = qid or self.current_qid
        if preview:
            correct = submitted = wrong = 0
            rows: list[dict] = []
            hint = "预览模式：点击「发题」后实时显示学生作答"
        else:
            correct = self.correct_count
            submitted = self.submitted
            wrong = max(0, submitted - correct)
            rows = self.wrong_answers
            hint = "等待学生提交…" if not submitted else "本题暂无错误答案"

        self.fill_correct_label.configure(text=f"答对 {correct} 人")
        self.fill_wrong_label.configure(text=f"答错 {wrong} 人 · 已提交 {submitted} 人")
        standard = self._fill_standard_text(qid)
        self.fill_standard_label.configure(
            text=f"标准答案：{standard}" if standard else "标准答案：未配置",
            fg=GREEN if standard else MUTED,
        )
        # 标准答案同样可点击：查看写对该答案的学生
        if standard:
            first = standard.split(" / ")[0]
            self.fill_standard_label.configure(cursor="hand2")
            self.fill_standard_label.bind(
                "<Button-1>",
                lambda _event, key=self._norm_answer(first): self._show_answer_detail(key),
            )
        else:
            self.fill_standard_label.configure(cursor="arrow")
            self.fill_standard_label.unbind("<Button-1>")

        text = self.wrong_text
        text.configure(state="normal")
        text.delete("1.0", "end")
        if not rows:
            text.insert("end", hint + "\n", "muted")
        else:
            for index, item in enumerate(rows):
                name = str(item.get("nickname") or item.get("student_id") or "匿名")
                answer = item.get("answer")
                if isinstance(answer, list):
                    answer = ",".join(str(part) for part in answer)
                answer = str(answer or "").strip()
                row_tag = f"row{index}"
                key = self._norm_answer(answer) if answer else ""
                # 点击错答行：查看填写同一答案的其他学生
                self.wrong_text.tag_bind(
                    row_tag, "<Button-1>", lambda _event, k=key: self._show_answer_detail(k)
                )
                self.wrong_text.tag_bind(
                    row_tag, "<Enter>", lambda _event: self.wrong_text.configure(cursor="hand2")
                )
                self.wrong_text.tag_bind(
                    row_tag, "<Leave>", lambda _event: self.wrong_text.configure(cursor="arrow")
                )
                self.wrong_text.insert("end", f"· {name}：", ("who", row_tag))
                self.wrong_text.insert("end", f"{answer or '（空）'}\n", ("answer", row_tag))
            if wrong > len(rows):
                text.insert("end", f"共 {wrong} 人答错，仅显示前 {len(rows)} 条\n", "muted")
        text.configure(state="disabled")

    def _card_online(self, parent) -> tk.Frame:
        card = tk.Frame(parent, bg=CARD, highlightbackground=BORDER, highlightthickness=1)
        tk.Label(card, text="在线学生", bg=CARD, fg=MUTED, font=FONT_UI).pack(anchor="w", padx=20, pady=(16, 0))
        self.online_label = tk.Label(card, text="0", bg=CARD, fg=ACCENT, font=FONT_HUGE)
        self.online_label.pack(anchor="w", padx=18)
        tk.Label(card, text="点击查看在线名单", bg=CARD, fg=MUTED, font=("Microsoft YaHei UI", 11)).pack(
            anchor="w", padx=22, pady=(0, 14)
        )
        self._bind_card_click(card, lambda: self._show_roster("online"))
        return card

    def _card_submitted(self, parent) -> tk.Frame:
        card = tk.Frame(parent, bg=CARD, highlightbackground=BORDER, highlightthickness=1)
        tk.Label(card, text="已提交 / 在线", bg=CARD, fg=MUTED, font=FONT_UI).pack(anchor="w", padx=20, pady=(16, 0))
        self.submitted_big = tk.Label(card, text="0 / 0", bg=CARD, fg=FG, font=FONT_BIG)
        self.submitted_big.pack(anchor="w", padx=18)
        tk.Label(card, text="点击查看已提交名单", bg=CARD, fg=MUTED, font=("Microsoft YaHei UI", 11)).pack(
            anchor="w", padx=22, pady=(0, 14)
        )
        self._bind_card_click(card, lambda: self._show_roster("submitted"))
        return card

    @staticmethod
    def _bind_card_click(card: tk.Widget, callback) -> None:
        """整张卡片（含内部文字）都可点击，鼠标呈手型。"""
        card.configure(cursor="hand2")
        card.bind("<Button-1>", lambda _event: callback())
        for child in card.winfo_children():
            child.configure(cursor="hand2")
            child.bind("<Button-1>", lambda _event: callback())

    def _show_roster(self, kind: str) -> None:
        """弹出在线学生 / 已提交学生名单（昵称 + 学号）。"""
        if not self.root.winfo_exists():
            return
        if kind == "online":
            title = "在线学生"
            subtitle = "当前连接正常的学生（JOIN 后实时刷新）"
            members = self.online_students
            empty_text = "暂无学生在线：学生加入课堂后会出现在这里"
        else:
            title = "已提交学生"
            qid = self.current_qid or "—"
            subtitle = f"题目 {qid} · 已提交 {len(self.submitted_students)} 人 / 在线 {self.online} 人"
            members = self.submitted_students
            empty_text = (
                "尚未发题，暂无提交名单"
                if not self.current_qid
                else f"题目 {self.current_qid} 暂无学生提交"
            )

        win = tk.Toplevel(self.root)
        win.title(title)
        win.configure(bg=CARD)
        win.transient(self.root)
        win.grab_set()
        win.resizable(False, True)

        body = tk.Frame(win, bg=CARD, padx=22, pady=18)
        body.pack(fill="both", expand=True)
        tk.Label(
            body,
            text=f"{title} · {len(members)} 人",
            bg=CARD,
            fg=FG,
            font=FONT_LABEL,
            anchor="w",
        ).pack(anchor="w")
        tk.Label(
            body,
            text=subtitle,
            bg=CARD,
            fg=MUTED,
            font=("Microsoft YaHei UI", 11),
            anchor="w",
            justify="left",
            wraplength=340,
        ).pack(anchor="w", pady=(4, 10))

        rows = max(3, min(len(members), 12))
        holder = tk.Frame(body, bg=CARD_ALT)
        holder.pack(fill="both", expand=True)
        scrollbar = tk.Scrollbar(
            holder,
            orient="vertical",
            width=10,
            bg=CARD_ALT,
            troughcolor=CARD,
            activebackground=BORDER,
            relief="flat",
            borderwidth=0,
            highlightthickness=0,
        )
        scrollbar.pack(side="right", fill="y")
        listing = tk.Text(
            holder,
            height=rows,
            width=34,
            bg=CARD_ALT,
            fg=FG,
            font=FONT_UI,
            relief="flat",
            borderwidth=0,
            wrap="word",
            padx=10,
            pady=8,
            cursor="arrow",
            yscrollcommand=scrollbar.set,
            highlightthickness=0,
        )
        scrollbar.configure(command=listing.yview)
        listing.pack(side="left", fill="both", expand=True)
        listing.tag_configure("empty", foreground=MUTED)
        if not members:
            listing.insert("end", empty_text + "\n", "empty")
        else:
            for member in members:
                nickname = str(member.get("nickname") or "").strip()
                student_id = str(member.get("student_id") or "")
                line = (
                    f"· {nickname}（{student_id}）"
                    if nickname and student_id
                    else f"· {nickname or student_id}"
                )
                listing.insert("end", line + "\n")
        listing.configure(state="disabled")

        tk.Button(
            body,
            text="关闭",
            command=win.destroy,
            bg=CARD_ALT,
            fg=FG,
            activebackground="#2b4264",
            activeforeground=FG,
            relief="flat",
            font=FONT_UI,
            padx=16,
            pady=6,
            cursor="hand2",
        ).pack(anchor="e", pady=(12, 0))
        win.bind("<Escape>", lambda _event: win.destroy())

        win.update_idletasks()
        width = 400
        height = win.winfo_reqheight()
        x = self.root.winfo_rootx() + max(0, (self.root.winfo_width() - width) // 2)
        y = self.root.winfo_rooty() + max(0, (self.root.winfo_height() - height) // 2)
        win.geometry(f"{width}x{height}+{x}+{y}")

    def _card_countdown(self, parent) -> tk.Frame:
        card = tk.Frame(parent, bg=CARD, highlightbackground=BORDER, highlightthickness=1)
        tk.Label(card, text="倒计时", bg=CARD, fg=MUTED, font=FONT_UI).pack(anchor="w", padx=20, pady=(14, 0))
        self.countdown_label = tk.Label(card, text="--:--", bg=CARD, fg=YELLOW, font=FONT_BIG)
        self.countdown_label.pack(anchor="w", padx=18)
        self.room_state_label = tk.Label(card, text="房间状态 IDLE", bg=CARD, fg=MUTED, font=FONT_UI)
        self.room_state_label.pack(anchor="w", padx=20, pady=(0, 12))
        return card

    def _build_footer(self, parent: tk.Frame) -> None:
        # 第一行：左侧题目条（可横向滚动，容纳自定义题目），右侧操作按钮；
        # 第二行单独显示提示，避免窄窗口下提示文字压住按钮。
        row = tk.Frame(parent, bg=BG)
        row.pack(fill="x")

        # 按钮先 pack(side="right")：窗口变窄时优先保住操作按钮，题目条自行收缩滚动
        actions = tk.Frame(row, bg=BG)
        actions.pack(side="right")
        self._build_action_buttons(actions)

        strip = tk.Frame(row, bg=BG)
        strip.pack(side="left", fill="x", expand=True, padx=(0, 10))
        tk.Label(strip, text="题目", bg=BG, fg=MUTED, font=FONT_UI).pack(side="left", padx=(0, 8))
        holder = tk.Frame(strip, bg=BG)
        holder.pack(side="left", fill="x", expand=True)
        self.question_canvas = tk.Canvas(holder, bg=BG, height=36, highlightthickness=0)
        self.question_canvas.pack(fill="x", expand=True)
        self.question_scroll = tk.Scrollbar(
            holder,
            orient="horizontal",
            command=self.question_canvas.xview,
            bg=CARD_ALT,
            troughcolor=BG,
            activebackground=BORDER,
            relief="flat",
            borderwidth=0,
            highlightthickness=0,
        )
        self.question_scroll.pack(fill="x")
        self.question_canvas.configure(xscrollcommand=self.question_scroll.set)
        self.question_inner = tk.Frame(self.question_canvas, bg=BG)
        self.question_canvas.create_window((0, 0), window=self.question_inner, anchor="nw")
        self.question_inner.bind(
            "<Configure>",
            lambda _event: self.question_canvas.configure(
                scrollregion=self.question_canvas.bbox("all")
            ),
        )
        self._rebuild_question_buttons()

        self.hint = tk.Label(
            parent,
            text="",
            bg=BG,
            fg=MUTED,
            font=FONT_UI,
            anchor="w",
            justify="left",
        )
        self.hint.pack(fill="x", pady=(4, 0))
        parent.bind(
            "<Configure>",
            lambda event: self.hint.configure(wraplength=max(240, event.width - 8)),
        )

    def _build_action_buttons(self, parent: tk.Frame) -> None:
        tk.Button(
            parent,
            text="上传题目",
            command=self._open_upload_dialog,
            bg=CARD_ALT,
            fg=ACCENT,
            activebackground="#2b4264",
            activeforeground=ACCENT,
            relief="flat",
            font=FONT_UI,
            padx=10,
            pady=6,
            cursor="hand2",
        ).pack(side="left", padx=(0, 10))
        tk.Button(
            parent,
            text="编辑题目",
            command=self._edit_selected_question,
            bg=CARD_ALT,
            fg=FG,
            activebackground="#2b4264",
            activeforeground=FG,
            relief="flat",
            font=FONT_UI,
            padx=8,
            pady=6,
            cursor="hand2",
        ).pack(side="left", padx=(0, 6))
        tk.Button(
            parent,
            text="删除题目",
            command=self._delete_selected_question,
            bg=CARD_ALT,
            fg=RED,
            activebackground="#3d1220",
            activeforeground=RED,
            relief="flat",
            font=FONT_UI,
            padx=8,
            pady=6,
            cursor="hand2",
        ).pack(side="left", padx=(0, 10))
        self.start_button = tk.Button(
            parent,
            text="发题",
            command=self._send_start,
            bg=ACCENT,
            fg=ACCENT_DARK,
            activebackground="#7adcf7",
            activeforeground=ACCENT_DARK,
            relief="flat",
            font=FONT_LABEL,
            padx=18,
            pady=6,
            cursor="hand2",
            disabledforeground="#5b718f",
        )
        self.start_button.pack(side="left", padx=(0, 6))
        self.batch_button = tk.Button(
            parent,
            text="批量发题",
            command=self._open_batch_dialog,
            bg=CARD_ALT,
            fg=ACCENT,
            activebackground="#2b4264",
            activeforeground=ACCENT,
            relief="flat",
            font=FONT_UI,
            padx=10,
            pady=6,
            cursor="hand2",
        )
        self.batch_button.pack(side="left", padx=(0, 6))
        self.close_button = tk.Button(
            parent,
            text="收卷",
            command=self._send_close,
            bg=CARD_ALT,
            fg=FG,
            activebackground="#2b4264",
            activeforeground=FG,
            relief="flat",
            font=FONT_LABEL,
            padx=14,
            pady=6,
            state="disabled",
            disabledforeground="#5b718f",
            cursor="hand2",
        )
        self.close_button.pack(side="left", padx=4)
        # v1.19：「新建课堂」与「新建房间」合并为顶部房间栏的单一「新建房间」按钮
        tk.Button(
            parent,
            text="重连服务器",
            command=self._connect_async,
            bg=BG,
            fg=MUTED,
            activebackground=CARD_ALT,
            activeforeground=FG,
            relief="flat",
            font=FONT_UI,
            padx=8,
            pady=6,
            cursor="hand2",
        ).pack(side="left", padx=(10, 0))

    def _question_state(self, qid: str) -> str:
        return str(
            next((item.get("state") for item in self.questions if item.get("qid") == qid), "DRAFT")
            or "DRAFT"
        ).upper()

    def _set_question_state(self, qid: str, state: str) -> None:
        for item in self.questions:
            if str(item.get("qid")) == qid:
                item["state"] = state

    def _refresh_start_button(self) -> None:
        """按「是否有题在答 + 当前题目状态」决定发题按钮是否可用。"""
        if not hasattr(self, "start_button"):
            return
        state = self._question_state(self.selected_qid)
        if not self.question_closed:
            self.start_button.configure(state="disabled", text="答题中", bg=CARD_ALT)
        elif state == "DRAFT":
            self.start_button.configure(state="normal", text="发题", bg=ACCENT, fg=ACCENT_DARK)
        elif state == "CLOSED":
            self.start_button.configure(state="disabled", text="已收卷", bg=CARD_ALT)
        else:
            self.start_button.configure(state="disabled", text="答题中", bg=CARD_ALT)

    def _rebuild_question_buttons(self) -> None:
        """按当前题目列表（内置 + 自定义）重建题目条按钮。"""
        inner = getattr(self, "question_inner", None)
        if inner is None:
            return
        for child in inner.winfo_children():
            child.destroy()
        self.qid_buttons: dict[str, tk.Button] = {}
        for question in self.questions:
            qid = str(question["qid"])
            button = tk.Button(
                inner,
                text=qid,
                command=lambda q=qid: self._select_question(q),
                bg=CARD_ALT,
                fg=FG,
                activebackground=ACCENT,
                activeforeground=ACCENT_DARK,
                relief="flat",
                font=("Consolas", 12, "bold"),
                width=4,
                cursor="hand2",
            )
            button.pack(side="left", padx=2, pady=1)
            self.qid_buttons[qid] = button
        if self.selected_qid not in self.qid_buttons:
            self.selected_qid = next(iter(self.qid_buttons), "")
        self._select_question(self.selected_qid, silent=True)
        self.question_canvas.update_idletasks()
        self.question_canvas.configure(scrollregion=self.question_canvas.bbox("all"))

    @staticmethod
    def _normalize_question(raw: dict) -> dict | None:
        qid = str(raw.get("qid") or "")
        if not qid:
            return None
        qtype = str(raw.get("qtype") or messages.Q_SINGLE)
        if qtype not in messages.VALID_QTYPES:
            qtype = messages.Q_SINGLE
        state = str(raw.get("state") or "DRAFT").upper()
        if state not in ("DRAFT", "LIVE", "CLOSED"):
            state = "DRAFT"
        return {
            "qid": qid,
            "qtype": qtype,
            "stem": str(raw.get("stem") or ""),
            "options": [str(item) for item in raw.get("options") or []],
            "correct": str(raw.get("correct") or ""),
            "accept": [str(item) for item in raw.get("accept") or []],
            "duration_s": int(raw.get("duration_s") or 60),
            "state": state,
        }

    def _replace_questions(self, items) -> None:
        """用服务端全量快照替换本地题目列表（删除的内置题随之消失）。"""
        questions = [
            question
            for question in (self._normalize_question(raw) for raw in items or [] if isinstance(raw, dict))
            if question is not None
        ]
        self.questions = questions
        self._rebuild_question_buttons()

    def _upsert_questions(self, items) -> list[str]:
        """新增或更新题目（Q_DEFINED 编辑/上传、旧版 WELCOME 自定义题），返回涉及 qid。"""
        changed: list[str] = []
        for raw in items or []:
            if not isinstance(raw, dict):
                continue
            question = self._normalize_question(raw)
            if question is None:
                continue
            qid = question["qid"]
            index = next(
                (idx for idx, item in enumerate(self.questions) if item.get("qid") == qid), None
            )
            if index is None:
                self.questions.append(question)
            else:
                self.questions[index] = question
            changed.append(qid)
        return changed

    def _on_canvas_configure(self, event=None) -> None:
        """窗口缩放会高频触发：100ms 去抖后重绘，且重绘读取最新统计状态。"""
        self._schedule_redraw()

    def _on_canvas_click(self, event) -> None:
        """点击柱状图柱子/条目：查看选择（或填写）该答案的学生。"""
        for x0, y0, x1, y1, key in self._hit_areas:
            if x0 <= event.x <= x1 and y0 <= event.y <= y1:
                self._show_answer_detail(key)
                return

    def _schedule_redraw(self, delay_ms: int = 100) -> None:
        if self._redraw_job is not None:
            try:
                self.root.after_cancel(self._redraw_job)
            except Exception:
                pass
        self._redraw_job = self.root.after(delay_ms, self._draw_chart)

    def _draw_chart(self) -> None:
        self._redraw_job = None
        canvas = self.canvas
        canvas.delete("all")
        self._hit_areas = []
        width = max(canvas.winfo_width(), 200)
        height = max(canvas.winfo_height(), 200)
        left, right = 58, width - 30
        top, bottom = 54, height - 58
        if bottom - top < 60:
            top, bottom = 30, height - 30

        if self.qtype == messages.Q_FILL:
            self._draw_fill_chart(canvas, left, right, top, bottom)
            return

        letters = ("A", "B", "C", "D")
        peak = max((int(self.counts.get(letter, 0)) for letter in letters), default=0)
        axis_max = max(peak, 1)

        # 5 档刻度 + 网格
        for step in range(0, 6):
            y = bottom - (bottom - top) * step / 5
            color = "#35547d" if step == 0 else "#21344f"
            canvas.create_line(left, y, right, y, fill=color, width=2 if step == 0 else 1)
            if peak > 0:
                canvas.create_text(
                    left - 12,
                    y,
                    text=str(round(axis_max * step / 5)),
                    anchor="e",
                    fill=MUTED,
                    font=("Consolas", 11),
                )

        slot = (right - left) / len(letters)
        bar_width = slot * 0.52
        # 收卷后按正确键高亮（multi 的 correct 是 "A,C"，可含多个键）
        correct_keys = set()
        if self.view_state == "closed" and self.correct:
            correct_keys = {part.strip() for part in self.correct.split(",") if part.strip()}

        for index, letter in enumerate(letters):
            value = int(self.counts.get(letter, 0))
            center = left + slot * (index + 0.5)
            bar_height = (bottom - top) * value / axis_max if peak > 0 else 0
            bar_top = bottom - bar_height
            x0, x1 = center - bar_width / 2, center + bar_width / 2
            hit = letter in correct_keys
            # 柱子 + 顶部票数 + 底部字母都可点击下钻
            self._hit_areas.append((x0, min(bar_top, bottom - 12), x1, bottom + 50, letter))

            if hit:
                fill, outline = "#14532d", GREEN
            else:
                fill, outline = "#1f6f8b", ACCENT

            if bar_height > 0:
                canvas.create_rectangle(x0, bar_top, x1, bottom, fill=fill, outline=outline, width=2)
            else:
                canvas.create_rectangle(x0, bottom - 3, x1, bottom, fill="#2b4264", outline="")

            canvas.create_text(
                center,
                bar_top - 20,
                text=str(value),
                fill=FG,
                font=("Microsoft YaHei UI", 26, "bold"),
            )
            canvas.create_text(
                center,
                bottom + 20,
                text=letter,
                fill=GREEN if hit else ACCENT,
                font=("Consolas", 20, "bold"),
            )
            if hit:
                canvas.create_text(
                    center,
                    bottom + 42,
                    text="正确答案",
                    fill=GREEN,
                    font=("Microsoft YaHei UI", 13, "bold"),
                )

        if peak == 0:
            canvas.create_text(
                (left + right) / 2,
                (top + bottom) / 2 - 10,
                text=(
                    "等待提交"
                    if self.view_state == "live"
                    else ("本题无人提交" if self.view_state == "closed" else "尚未发题")
                ),
                fill=MUTED,
                font=("Microsoft YaHei UI", 22, "bold"),
            )

    def _draw_fill_chart(self, canvas, left: int, right: int, top: int, bottom: int) -> None:
        """填空题不画柱图：收卷后展示「归一化答案 Top3 + 次数 + 占比条」。"""
        if self.view_state != "closed":
            if self.view_state == "draft":
                text = "尚未发题\n发题后显示答案分布"
            else:
                text = f"已提交 {self.submitted} 人\n答案分布将在收卷后汇总（Top3）"
            canvas.create_text(
                (left + right) / 2,
                (top + bottom) / 2,
                text=text,
                fill=MUTED,
                font=("Microsoft YaHei UI", 20, "bold"),
                justify="center",
            )
            return
        ranked = sorted(self.freq.items(), key=lambda item: (-item[1], item[0]))[:3]
        if not ranked:
            canvas.create_text(
                (left + right) / 2,
                (top + bottom) / 2,
                text="本题无人提交",
                fill=MUTED,
                font=("Microsoft YaHei UI", 22, "bold"),
            )
            return

        peak = max(count for _, count in ranked)
        label_w = 240
        bar_left = left + label_w
        bar_right = right - 110
        slot = (bottom - top) / 3
        for index, (text, count) in enumerate(ranked):
            center_y = top + slot * (index + 0.5)
            bar_h = min(slot * 0.44, 46)
            self._hit_areas.append((left, center_y - bar_h / 2, right, center_y + bar_h / 2, text))
            canvas.create_rectangle(
                left,
                center_y - bar_h / 2,
                bar_left - 12,
                center_y + bar_h / 2,
                fill=CARD_ALT,
                outline="",
            )
            canvas.create_text(
                left + 10,
                center_y,
                text=f"{index + 1}. {text}",
                anchor="w",
                fill=FG,
                font=("Microsoft YaHei UI", 15, "bold"),
            )
            width_px = (bar_right - bar_left) * count / peak if peak else 0
            canvas.create_rectangle(
                bar_left, center_y - bar_h / 2, bar_left + width_px, center_y + bar_h / 2,
                fill="#1f6f8b", outline=ACCENT, width=2,
            )
            canvas.create_text(
                right - 8,
                center_y,
                text=f"{count} 次",
                anchor="e",
                fill=ACCENT,
                font=("Consolas", 16, "bold"),
            )

    # ------------------------------------------------------------------ network
    def _make_client(self) -> NetClient:
        return NetClient(
            self.host,
            self.port,
            self.room_id,
            heartbeat_s=self.heartbeat_s,
            on_message=lambda msg: self.events.put(("msg", msg)),
            on_state=lambda event, detail: self.events.put(("state", (event, detail))),
        )

    # ------------------------------------------------------------------ 聊天（v1.23）
    @staticmethod
    def _chat_thread_key(msg: dict) -> str:
        if msg.get("scope") == messages.CHAT_SCOPE_ROOM:
            return messages.CHAT_SCOPE_ROOM
        peer = msg.get("to") if msg.get("sender_role") == messages.ROLE_TEACHER else msg.get("sender_id")
        return f"dm:{peer or ''}"

    def _chat_thread_label(self, key: str) -> str:
        if key == messages.CHAT_SCOPE_ROOM:
            return "# 课堂频道"
        sid = key[3:] if key.startswith("dm:") else key
        name = ""
        for member in self.online_students:
            if str(member.get("student_id")) == sid:
                name = str(member.get("nickname") or "")
                break
        return f"{sid} {name}".strip()

    def _open_chat_window(self) -> None:
        """懒加载独立窗口：主窗口是大屏，绝不能显示私聊正文。"""
        if self.chat_window is not None and self.chat_window.winfo_exists():
            self.chat_window.deiconify()
            self.chat_window.lift()
            return
        win = tk.Toplevel(self.root)
        self.chat_window = win
        win.title(f"课堂消息 · 房间 {self.room_id}")
        win.configure(bg=BG)
        win.geometry("880x640")
        win.minsize(720, 480)
        win.protocol("WM_DELETE_WINDOW", self._close_chat_window)

        head = tk.Frame(win, bg=BG)
        head.pack(fill="x", padx=14, pady=(12, 6))
        tk.Label(head, text="课堂消息", bg=BG, fg=FG, font=FONT_LABEL).pack(side="left")
        self.chat_window_status = tk.Label(
            head, text="", bg=BG, fg=MUTED, font=("Microsoft YaHei UI", 10), anchor="w"
        )
        self.chat_window_status.pack(side="left", padx=(12, 0))

        ctrl = tk.Frame(win, bg=BG)
        ctrl.pack(fill="x", padx=14, pady=(0, 6))
        self.chat_mute_all_var = tk.BooleanVar(value=self.chat_mute_all)
        tk.Checkbutton(
            ctrl,
            text="全员禁言",
            variable=self.chat_mute_all_var,
            command=self._toggle_mute_all,
            bg=BG,
            fg=FG,
            selectcolor=CARD_ALT,
            activebackground=BG,
            activeforeground=FG,
            font=FONT_UI,
        ).pack(side="left")
        self.chat_mute_one_var = tk.BooleanVar(value=False)
        self.chat_mute_one_box = tk.Checkbutton(
            ctrl,
            text="禁言当前学生",
            variable=self.chat_mute_one_var,
            command=self._toggle_mute_one,
            bg=BG,
            fg=FG,
            selectcolor=CARD_ALT,
            activebackground=BG,
            activeforeground=FG,
            font=FONT_UI,
        )
        self.chat_mute_one_box.pack(side="left", padx=(14, 0))
        tk.Button(
            ctrl,
            text="刷新名单",
            command=self._refresh_chat_threads,
            bg=CARD_ALT,
            fg=FG,
            activebackground=BORDER,
            activeforeground=FG,
            relief="flat",
            font=FONT_UI,
            padx=10,
            cursor="hand2",
        ).pack(side="right")

        body = tk.Frame(win, bg=BG)
        body.pack(fill="both", expand=True, padx=14, pady=(0, 10))

        left = tk.Frame(body, bg=CARD, highlightbackground=BORDER, highlightthickness=1)
        left.pack(side="left", fill="y", padx=(0, 10))
        tk.Label(left, text="会话", bg=CARD, fg=MUTED, font=("Microsoft YaHei UI", 10)).pack(
            anchor="w", padx=10, pady=(8, 4)
        )
        self.chat_thread_list = tk.Listbox(
            left,
            width=26,
            bg=CARD,
            fg=FG,
            selectbackground=ACCENT_DARK,
            selectforeground=FG,
            relief="flat",
            highlightthickness=0,
            activestyle="none",
            exportselection=False,
            font=("Microsoft YaHei UI", 11),
        )
        self.chat_thread_list.pack(fill="both", expand=True, padx=6, pady=(0, 8))
        self.chat_thread_list.bind("<<ListboxSelect>>", self._on_chat_thread_pick)

        right = tk.Frame(body, bg=CARD, highlightbackground=BORDER, highlightthickness=1)
        right.pack(side="left", fill="both", expand=True)

        # 输入区必须先 pack（side=bottom）：若先 pack 了 expand=True 的聊天视图，
        # Tk 会把它撑满可用空间，后 pack 的输入行会被挤到窗口外（v1.26 修复）。
        input_row = tk.Frame(right, bg=CARD)
        input_row.pack(side="bottom", fill="x", padx=10, pady=(6, 10))
        self.chat_mention_var = tk.StringVar(value="不提及")
        self.chat_mention_pick = ttk.Combobox(
            input_row,
            textvariable=self.chat_mention_var,
            state="readonly",
            width=14,
            values=["不提及", "@所有人"],
        )
        self.chat_mention_pick.pack(side="left", padx=(0, 8))
        self.chat_input = tk.Entry(
            input_row,
            bg=CARD_ALT,
            fg=FG,
            insertbackground=FG,
            relief="flat",
            font=("Microsoft YaHei UI", 11),
        )
        self.chat_input.pack(side="left", fill="x", expand=True, ipady=5)
        self.chat_input.bind("<Return>", lambda _event: self._send_chat())
        tk.Button(
            input_row,
            text="发送",
            command=self._send_chat,
            bg=ACCENT,
            fg=ACCENT_DARK,
            activebackground="#7adcf7",
            activeforeground=ACCENT_DARK,
            relief="flat",
            font=FONT_UI,
            padx=14,
            cursor="hand2",
        ).pack(side="left", padx=(8, 0))

        view_wrap = tk.Frame(right, bg=CARD)
        view_wrap.pack(fill="both", expand=True, padx=10, pady=(10, 0))
        scrollbar = tk.Scrollbar(view_wrap, orient="vertical", width=10, relief="flat")
        scrollbar.pack(side="right", fill="y")
        self.chat_view = tk.Text(
            view_wrap,
            height=8,
            width=40,
            wrap="word",
            bg=CARD,
            fg=FG,
            relief="flat",
            font=("Microsoft YaHei UI", 11),
            state="disabled",
            yscrollcommand=scrollbar.set,
        )
        self.chat_view.pack(side="left", fill="both", expand=True)
        scrollbar.configure(command=self.chat_view.yview)
        self.chat_view.tag_configure("mine", foreground=ACCENT)
        self.chat_view.tag_configure("private", foreground=YELLOW)
        self.chat_view.tag_configure("student", foreground=GREEN)
        self.chat_view.tag_configure("notice", foreground=MUTED)

        self._refresh_chat_threads()
        self._render_chat_view()
        self._apply_chat_state_to_widgets()
        self._request_chat_history(self.chat_active)

    def _close_chat_window(self) -> None:
        if self.chat_window is not None:
            try:
                self.chat_window.destroy()
            except tk.TclError:
                pass
        self.chat_window = None
        self._refresh_chat_button()

    def _chat_widgets_ready(self) -> bool:
        return self.chat_window is not None and self.chat_window.winfo_exists()

    def _refresh_chat_button(self) -> None:
        if not hasattr(self, "chat_button"):
            return
        total = sum(self.chat_unread.values())
        self.chat_button.configure(text=f"消息 ({total})" if total else "消息")

    def _refresh_chat_threads(self) -> None:
        if not self._chat_widgets_ready():
            return
        rows: list[tuple[str, str]] = [(messages.CHAT_SCOPE_ROOM, "# 课堂频道")]
        seen: set[str] = set()
        for member in self.online_students:
            sid = str(member.get("student_id") or "")
            if not sid or sid in seen:
                continue
            seen.add(sid)
            rows.append((f"dm:{sid}", self._chat_thread_label(f"dm:{sid}")))
        for key in self.chat_threads:
            if key.startswith("dm:") and key[3:] not in seen:
                seen.add(key[3:])
                rows.append((key, self._chat_thread_label(key)))
        self.chat_thread_rows = [key for key, _ in rows]
        self.chat_thread_list.delete(0, tk.END)
        for key, label in rows:
            unread = self.chat_unread.get(key, 0)
            mark = f" ●{unread}" if unread else ""
            self.chat_thread_list.insert(tk.END, f"{label}{mark}")
        if self.chat_active in self.chat_thread_rows:
            index = self.chat_thread_rows.index(self.chat_active)
            self.chat_thread_list.selection_set(index)
            self.chat_thread_list.see(index)
        self._refresh_chat_button()

    def _on_chat_thread_pick(self, _event=None) -> None:
        selection = self.chat_thread_list.curselection()
        if not selection:
            return
        index = int(selection[0])
        if index >= len(self.chat_thread_rows):
            return
        self.chat_active = self.chat_thread_rows[index]
        self.chat_unread.pop(self.chat_active, None)
        self._refresh_chat_threads()
        self._render_chat_view()
        self._apply_chat_state_to_widgets()
        self._request_chat_history(self.chat_active)

    def _request_chat_history(self, key: str) -> None:
        if not self.room_id or not self.joined_room():
            return
        if key == messages.CHAT_SCOPE_ROOM:
            scope, peer = messages.CHAT_SCOPE_ROOM, ""
        else:
            scope, peer = messages.CHAT_SCOPE_PRIVATE, key[3:]
        self.client.send(
            messages.make(
                messages.CHAT_HISTORY, self.room_id, scope=scope, peer_id=peer, limit=50
            )
        )

    def joined_room(self) -> bool:
        """教师端是否已进入房间（用于聊天/房间列表的发送前置判断）。"""
        return bool(self.room_id) and not self.room_missing

    def _render_chat_view(self) -> None:
        if not self._chat_widgets_ready():
            return
        self.chat_view.configure(state="normal")
        self.chat_view.delete("1.0", "end")
        items = self.chat_threads.get(self.chat_active, [])
        for item in items[-200:]:
            self._insert_chat_line(item)
        if not items:
            self.chat_view.insert("end", "还没有消息。\n", "notice")
        self.chat_view.configure(state="disabled")
        self.chat_view.see("end")

    def _insert_chat_line(self, item: dict) -> None:
        ts = time.strftime("%H:%M", time.localtime(int(item.get("ts") or 0) / 1000))
        mine = item.get("sender_id") == self.teacher_id
        who = "老师（我）" if mine else (item.get("sender_name") or item.get("sender_id") or "学生")
        prefix = "私聊 · " if item.get("scope") == messages.CHAT_SCOPE_PRIVATE else ""
        mentions = item.get("mentions") or []
        mention = ""
        if mentions and item.get("sender_role") == messages.ROLE_STUDENT:
            mention = "（@ 你）" if self.teacher_id in mentions else ""
        tag = "mine" if mine else (
            "private" if item.get("scope") == messages.CHAT_SCOPE_PRIVATE else "student"
        )
        self.chat_view.insert(
            "end", f"[{ts}] {prefix}{who}{mention}：{item.get('text', '')}\n", tag
        )

    def _apply_chat_welcome(self, msg: dict) -> None:
        self.chat_enabled = bool(msg.get("chat_enabled", True))
        self.chat_max_chars = int(msg.get("chat_max_chars") or messages.CHAT_MAX_CHARS)
        self.chat_mute_all = bool(msg.get("chat_mute_all"))
        self._apply_chat_state_to_widgets()

    def _apply_chat_state(self, msg: dict) -> None:
        self.chat_mute_all = bool(msg.get("mute_all"))
        if msg.get("locked") is not None:
            self.chat_room_locked = bool(msg.get("locked"))
        if msg.get("max_chars") is not None:
            self.chat_max_chars = int(msg.get("max_chars") or messages.CHAT_MAX_CHARS)
        if msg.get("muted_ids") is not None:
            self.chat_muted_ids = {str(item) for item in msg.get("muted_ids") or []}
        self._apply_chat_state_to_widgets()

    def _apply_chat_state_to_widgets(self) -> None:
        if self._chat_widgets_ready():
            self.chat_mute_all_var.set(self.chat_mute_all)
            sid = self.chat_active[3:] if self.chat_active.startswith("dm:") else ""
            is_dm = bool(sid)
            self.chat_mute_one_box.configure(state="normal" if is_dm else "disabled")
            self.chat_mute_one_var.set(bool(sid and sid in self.chat_muted_ids))
            values = ["不提及", "@所有人"] + [
                str(member.get("student_id") or "")
                for member in self.online_students
                if member.get("student_id")
            ]
            self.chat_mention_pick.configure(values=values)
            if self.chat_mention_var.get() not in values:
                self.chat_mention_var.set("不提及")
            total = sum(self.chat_unread.values())
            suffix = f" · 未读 {total}" if total else ""
            lock = " · 答题中频道只读" if self.chat_room_locked else ""
            self.chat_window_status.configure(text=f"房间 {self.room_id}{lock}{suffix}")
        self._refresh_chat_button()

    def _on_chat_message(self, msg: dict) -> None:
        key = self._chat_thread_key(msg)
        bucket = self.chat_threads.setdefault(key, [])
        seq = int(msg.get("seq") or 0)
        if any(int(item.get("seq") or 0) == seq for item in bucket):
            return
        bucket.append(dict(msg))
        bucket.sort(key=lambda item: int(item.get("seq") or 0))
        visible = self._chat_widgets_ready() and self.chat_active == key
        if not visible:
            self.chat_unread[key] = self.chat_unread.get(key, 0) + 1
            self._refresh_chat_threads()
            return
        self._render_chat_view()
        self._refresh_chat_threads()

    def _on_chat_history(self, msg: dict) -> None:
        scope = msg.get("scope")
        if scope == messages.CHAT_SCOPE_ROOM:
            key = messages.CHAT_SCOPE_ROOM
        else:
            key = f"dm:{msg.get('peer_id') or ''}"
        bucket = self.chat_threads.setdefault(key, [])
        known = {int(item.get("seq") or 0) for item in bucket}
        for item in msg.get("messages") or []:
            if not isinstance(item, dict):
                continue
            seq = int(item.get("seq") or 0)
            if seq in known:
                continue
            bucket.append(dict(item))
            known.add(seq)
        bucket.sort(key=lambda item: int(item.get("seq") or 0))
        if self.chat_active == key:
            self._render_chat_view()
        self._refresh_chat_threads()

    def _send_chat(self) -> None:
        if not self._chat_widgets_ready() or not self.room_id:
            return
        text = self.chat_input.get().strip()
        if not text:
            return
        if len(text) > self.chat_max_chars:
            self.chat_window_status.configure(
                text=f"消息太长：最多 {self.chat_max_chars} 字", fg=RED
            )
            return
        is_dm = self.chat_active.startswith("dm:")
        scope = messages.CHAT_SCOPE_PRIVATE if is_dm else messages.CHAT_SCOPE_ROOM
        to = self.chat_active[3:] if is_dm else ""
        mentions: list[str] = []
        picked = self.chat_mention_var.get()
        if not is_dm:
            if picked == "@所有人":
                mentions = [messages.CHAT_MENTION_ALL]
            elif picked and picked not in ("不提及",):
                mentions = [picked]
        frame = messages.make(
            messages.CHAT_SEND,
            self.room_id,
            scope=scope,
            to=to,
            text=text,
            client_msg_id=uuid.uuid4().hex,
            mentions=mentions,
        )
        self.chat_send_refs[frame["msg_id"]] = text
        self.client.send(frame)
        self.chat_input.delete(0, "end")
        self.chat_mention_var.set("不提及")

    def _toggle_mute_all(self) -> None:
        if not self.room_id:
            return
        self.client.send(
            messages.make(
                messages.CHAT_MUTE,
                self.room_id,
                scope="all",
                student_id="",
                muted=bool(self.chat_mute_all_var.get()),
            )
        )

    def _toggle_mute_one(self) -> None:
        if not self.room_id or not self.chat_active.startswith("dm:"):
            return
        sid = self.chat_active[3:]
        self.client.send(
            messages.make(
                messages.CHAT_MUTE,
                self.room_id,
                scope="student",
                student_id=sid,
                muted=bool(self.chat_mute_one_var.get()),
            )
        )

    def _reset_chat(self) -> None:
        self._close_chat_window()
        self.chat_threads.clear()
        self.chat_unread.clear()
        self.chat_send_refs.clear()
        self.chat_active = messages.CHAT_SCOPE_ROOM
        self.chat_mute_all = False
        self.chat_muted_ids.clear()
        self.chat_room_locked = False
        self._refresh_chat_button()

    def _switch_room(self, room_id: str, title: str) -> None:
        """切到另一个房间（新建课堂）：先断开旧房间的连接，再用新 room_id 重连。

        服务端按房间隔离会话，同一个 teacher_id 可以在不同房间各有一条会话，
        因此这里必须关掉旧连接，避免旧房间继续显示「老师在线」。
        """
        # 聊天按房间隔离：切房必须清空，否则 A 班私聊会画到 B 班窗口里
        self._reset_chat()
        self.room_id = room_id
        self.room_missing = False
        self._no_room_prompted = False
        self._creating_room = False
        save_last_room(room_id)
        old = self.client
        old.auto_reconnect = False
        try:
            old.close()
        except Exception:  # noqa: BLE001 - 关闭旧连接失败不影响换房
            log.warning("关闭旧连接失败", exc_info=True)
        self.client = self._make_client()
        self.online = 0
        self.online_students = []
        self.submitted_students = []
        self.online_label.configure(text="0")
        self.submitted_label.configure(text="submitted 0 / 0")
        self.submitted_big.configure(text="0 / 0")
        self._set_room_state("IDLE")
        self.root.title(f"ClassLive Teacher · 老师端大屏 · 房间 {room_id}")
        self.room_label.configure(text=f"房间 {room_id}")
        self.hint.configure(
            text=f"正在进入课堂「{title}」（房间 {room_id}）…",
            fg=MUTED,
        )
        self._set_status(f"正在进入课堂（房间 {room_id}）", GREEN, ACCENT_DARK)
        self._refresh_start_button()
        threading.Thread(target=self._do_connect, name="teacher-connect", daemon=True).start()
        log.info("切换到房间 %s（%s）", room_id, title)

    def _enter_lobby_mode(self, status: str = "") -> None:
        """v1.19：进入「未加入任何房间」状态。

        触发场景：服务端一间房都没有，或教师上次所在的房间已被删除。
        这里保留一条**未 JOIN** 的 TCP：既能订阅房间列表，也能在零房间时直接建房
        （服务端 v1.19 允许未加入的教师连接发 ROOM_CREATE）。
        """
        self._reset_chat()
        old = self.client
        old.auto_reconnect = False
        try:
            old.close()
        except Exception:  # noqa: BLE001 - 关闭旧连接失败不影响进入大厅
            log.warning("关闭旧连接失败", exc_info=True)
        self.room_id = ""
        self.room_missing = True
        self.client = self._make_client()
        self.online = 0
        self.online_students = []
        self.submitted_students = []
        self.online_label.configure(text="0")
        self.submitted_label.configure(text="submitted 0 / 0")
        self.submitted_big.configure(text="0 / 0")
        self._set_room_state("IDLE")
        self.room_label.configure(text="未加入房间")
        self.root.title("ClassLive Teacher · 老师端大屏 · 未加入房间")
        self.hint.configure(
            text="当前没有任何房间：点顶部「新建房间」创建一间，建好后会自动进入。", fg=MUTED
        )
        self._set_status(
            status or "还没有房间：请点击「新建房间」创建第一间课堂", YELLOW, "#3a2f07"
        )
        self._render_rooms()
        self._refresh_start_button()
        threading.Thread(
            target=self._do_connect_lobby, name="teacher-connect", daemon=True
        ).start()
        log.info("教师端进入未加入房间状态")

    def _do_connect_lobby(self) -> None:
        """大厅模式：只建 TCP、不 JOIN（JOIN 需要房间存在）。"""
        client = self.client
        if not client.connect():
            return
        if client is not self.client:
            client.auto_reconnect = False
            client.close()
            return
        client.send(messages.make(messages.ROOM_LIST, self.default_room_id))

    def _after_room_list(self) -> None:
        """大厅模式拿到房间列表后：有房间就进去，没有就提示建房。"""
        if not self.room_missing or self._creating_room:
            return
        rows = [item for item in self.room_rows if item.get("room_id")]
        if rows:
            first = rows[0]
            target = str(first.get("room_id"))
            self._switch_room(target, str(first.get("title") or target))
            return
        self._prompt_no_room()

    def _prompt_no_room(self) -> None:
        if self._no_room_prompted or not self.root.winfo_exists():
            return
        self._no_room_prompted = True
        messagebox.showinfo(
            "还没有房间",
            "当前没有任何课堂房间。\n点击顶部「新建房间」创建一间，创建后会自动进入该房间。",
            parent=self.root,
        )

    def _connect_async(self) -> None:
        if self.client.is_connected:
            self._set_status("已连接", GREEN, ACCENT_DARK)
            if self.room_missing:
                # 大厅模式重连：不 JOIN，只重新订阅房间列表
                self.client.send(messages.make(messages.ROOM_LIST, self.default_room_id))
            return
        self._set_status("正在连接服务端…", YELLOW, "#3a2f07")
        target = self._do_connect_lobby if self.room_missing else self._do_connect
        threading.Thread(target=target, name="teacher-connect", daemon=True).start()

    def _do_connect(self) -> None:
        # v1.23：连接线程跑起来之后可能又切了房（self.client 已被替换）。这里只认开线程
        # 那一刻的对象，避免两次切房的 JOIN 打到同一条/错误的一条 TCP 上。
        client = self.client
        if not client.connect():
            return
        if client is not self.client:
            client.auto_reconnect = False
            client.close()
            log.info("切房竞态：丢弃过期的连接线程")
            return
        if not client.join(self.teacher_id, "老师", messages.ROLE_TEACHER, token=self.join_token):
            log.warning("JOIN 发送失败")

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
        self._update_countdown()
        self.root.after(100, self._poll_events)

    def _handle_state(self, event: str, detail: str) -> None:
        if event == "connected":
            self._set_status("已连接，正在加入房间…", YELLOW, "#3a2f07")
        elif event == "connect_failed":
            self._set_status("连接失败：请先启动服务端", RED, "#3d1220")
        elif event == "disconnected":
            self._set_status("连接断开，自动重连中…", YELLOW, "#3a2f07")
        elif event == "reconnecting":
            self._set_status(detail or "重连中…", YELLOW, "#3a2f07")
        elif event == "reconnected":
            self._set_status("重连成功", GREEN, ACCENT_DARK)
        elif event == "reconnect_failed":
            self._set_status("重连失败，请检查服务端", RED, "#3d1220")
        elif event == "suspect":
            # v1.24：服务端 30s 判 SUSPECT，客户端提前提示，避免大屏静默掉线
            self._set_status(detail or "网络不稳定，请勿关闭教师端", YELLOW, "#3a2f07")
        elif event == "suspect_cleared":
            if self.room_id:
                self._set_status("网络已恢复", GREEN, ACCENT_DARK)
        elif event == "protocol_error":
            self._set_status("协议错误，连接已断开", RED, "#3d1220")

    def _handle_message(self, msg: dict) -> None:
        msg_type = msg["type"]
        if msg_type == messages.WELCOME:
            self._set_status("已加入房间", GREEN, ACCENT_DARK)
            self._set_room_state(msg["room_state"])
            self._apply_chat_welcome(msg)
            # 加入成功后拉一次房间列表，填充「课堂」下拉框
            self.client.send(messages.make(messages.ROOM_LIST, self.room_id))
            if isinstance(msg.get("questions"), list):
                self._replace_questions(msg["questions"])
                self.hint.configure(
                    text=f"已同步 {len(self.questions)} 道题目（含教师的编辑/删除结果）", fg=MUTED
                )
            else:
                added = self._upsert_questions(msg.get("custom_questions"))
                if added:
                    self._rebuild_question_buttons()
                    self.hint.configure(
                        text=f"已恢复 {len(added)} 道自定义题目：{'、'.join(added)}", fg=MUTED
                    )
            # v1.24：room_state=CLOSED 说明本房间题目都已收卷，此时点「发题」必然 1004。
            # 与其让老师撞一次错误码，不如在首屏直接给出下一步动作。
            if str(msg.get("room_state") or "").upper() == "CLOSED":
                self.hint.configure(
                    text="上一轮题目已全部收卷：点顶部「新建房间」开启新一轮（本房间仅保留历史统计）",
                    fg=YELLOW,
                )
            # 服务端从 DB 恢复了上一轮进度时才询问；ACTIVE 说明有题正在进行，先不打断
            if (
                msg.get("restored")
                and msg.get("room_state") != "ACTIVE"
                and not self._room_prompted
            ):
                self._room_prompted = True
                last_qid = str(msg.get("last_qid") or "")
                self.root.after(200, lambda: self._prompt_room_choice(last_qid))
        elif msg_type == messages.Q_STARTED:
            self._on_q_started(msg)
        elif msg_type == messages.BATCH_STARTED:
            self._on_batch_started(msg)
        elif msg_type == messages.STATS:
            self._on_stats(msg)
        elif msg_type == messages.Q_CLOSED:
            self._on_q_closed(msg)
        elif msg_type == messages.Q_DEFINED:
            self._on_q_defined(msg)
        elif msg_type == messages.Q_REMOVED:
            self._on_q_removed(msg)
        elif msg_type == messages.ROOM_RESET:
            self._on_room_reset(msg)
        elif msg_type == messages.ROOM_CREATED:
            self._on_room_created(msg)
        elif msg_type == messages.ROOM_LIST_RESULT:
            self.room_rows = [
                item for item in msg.get("rooms") or [] if isinstance(item, dict)
            ]
            self._render_rooms()
            self._after_room_list()
        elif msg_type == messages.ROOM_CLOSED:
            self._on_room_closed_event(msg)
        elif msg_type == messages.CHAT_MESSAGE:
            self._on_chat_message(msg)
        elif msg_type == messages.CHAT_STATE:
            self._apply_chat_state(msg)
        elif msg_type == messages.CHAT_HISTORY_RESULT:
            self._on_chat_history(msg)
        elif msg_type == messages.ERROR:
            code = int(msg["code"])
            detail = str(msg.get("msg") or "")
            ref = str(msg.get("ref_msg_id") or "")
            if ref and ref in self.chat_send_refs:
                # 聊天发送失败（如对方已离线）：只提示，不影响答题面板状态
                self.chat_send_refs.pop(ref, None)
                friendly_chat = TEACHER_FRIENDLY_ERROR.get(code, "消息发送失败，请重试")
                if self._chat_widgets_ready():
                    self.chat_window_status.configure(text=friendly_chat, fg=RED)
                self._set_status(friendly_chat, RED, "#3d1220")
                return
            if code == E_PERSIST_FAILED and detail:
                # A1：数据风险告警以服务端详情为主文案，不能被通用“请重试”盖掉
                friendly = detail
            else:
                friendly = TEACHER_FRIENDLY_ERROR.get(code, "操作失败，请重试")
            self._set_status(friendly, RED, "#3d1220")
            self.hint.configure(text=f"错误码 {code}" + (f" · {detail}" if detail else ""), fg=RED)
            log.warning("服务端错误 code=%s msg=%s", code, detail)
            self._creating_room = False
            if code == E_ROOM_NOT_FOUND and not self.room_missing and not self.current_qid:
                # v1.19：上次所在的房间已经被删掉了 → 回到「未加入房间」，等教师重新选/建房
                self._enter_lobby_mode("房间已不存在（可能已被删除）：请新建房间或进入其它房间")
        log.info("收到 %s", msg_type)

    def _on_q_started(self, msg: dict) -> None:
        # 单题发题：只切换页面状态，保留其他题目的历史统计/收卷快照
        self.batch_qids = []
        self.current_qid = msg["qid"]
        self.view_qid = msg["qid"]
        self.view_state = "live"
        self._set_question_state(msg["qid"], "LIVE")
        self.question_closed = False
        self.correct = ""
        self.qtype = str(msg.get("qtype") or messages.Q_SINGLE)
        self.freq = {}
        self.wrong_answers = []
        self.answer_students = {}
        self.online_students = []
        self.submitted_students = []
        self.correct_count = 0
        self.submitted = 0
        self.counts = {letter: 0 for letter in ("A", "B", "C", "D")}
        self.qid_badge.configure(text=msg["qid"], fg=ACCENT)
        options = [str(item) for item in msg.get("options") or []]
        if options:
            options_text = "　".join(f"{chr(ord('A') + i)}. {text}" for i, text in enumerate(options))
            self.stem_label.configure(text=f"{msg['stem']}\n{options_text}", fg=FG)
            self.chart_title.configure(text="本题统计 · 选项被选次数")
        else:
            self.stem_label.configure(text=f"{msg['stem']}\n（填空题：学生输入文本答案）", fg=FG)
            self.chart_title.configure(text="本题统计 · 答案分布 Top3")
        for label in self.count_labels.values():
            label.configure(text="0" if options else "—")
        self._apply_qtype_layout(self.qtype)
        if self.qtype == messages.Q_FILL:
            self._render_fill_report()
        self.remaining_ms = max(0, int(msg["deadline_ts"]) - int(msg["server_ts"]))
        self.countdown_anchor = time.monotonic()
        self.close_button.configure(state="normal", bg=CARD_ALT)
        self._set_status(f"已发题 {msg['qid']}", GREEN, ACCENT_DARK)
        self._refresh_start_button()
        if self.qtype == messages.Q_FILL:
            self.hint.configure(
                text=f"题目 {msg['qid']} 已广播：点击错答条目、标准答案或柱状图可查看作答学生", fg=GREEN
            )
        else:
            self.hint.configure(
                text=f"题目 {msg['qid']} 已广播：点击 A~D 卡片或柱子可查看选择该选项的学生", fg=GREEN
            )
        self._schedule_redraw()

    def _on_batch_started(self, msg: dict) -> None:
        """服务端已把多道题同时置为 LIVE：批内共用 msg.deadline_ts 一个总截止时间。"""
        questions = [dict(item) for item in msg.get("questions") or [] if item.get("qid")]
        if not questions:
            return
        self.batch_qids = [str(item["qid"]) for item in questions]
        for qid in self.batch_qids:
            self._set_question_state(qid, "LIVE")
        deadline_ts = int(msg.get("deadline_ts") or 0)
        server_ts = int(msg.get("server_ts") or 0) or messages.now_ts()
        self.remaining_ms = max(0, deadline_ts - server_ts)
        self.countdown_anchor = time.monotonic()
        self.batch_deadline_mono = self.countdown_anchor + self.remaining_ms / 1000
        self._show_live_question(self.batch_qids[0])
        self._set_status(f"已批量发题 {len(self.batch_qids)} 道", GREEN, ACCENT_DARK)
        self._refresh_start_button()
        self.hint.configure(
            text=(
                f"已批量发题：{'、'.join(self.batch_qids)}（共 {len(self.batch_qids)} 题，"
                f"共享总时长 {self.remaining_ms // 1000} 秒）；学生按顺序作答，点题目条可切换查看"
            ),
            fg=GREEN,
        )

    def _show_live_question(self, qid: str) -> None:
        """把大屏切到正在答题的某一题：展示它的实时统计（批量时可按题切换）。"""
        question = next((item for item in self.questions if item.get("qid") == qid), None)
        if question is None:
            return
        self.view_qid = qid
        self.current_qid = qid
        self.view_state = "live"
        self.correct = ""
        self.qtype = str(question.get("qtype") or messages.Q_SINGLE)
        self.freq = {}
        self.wrong_answers = []
        self.answer_students = {}
        self.submitted_students = []
        self.correct_count = 0
        self.submitted = 0
        self.counts = {letter: 0 for letter in ("A", "B", "C", "D")}
        index = self.batch_qids.index(qid) + 1 if qid in self.batch_qids else 0
        badge = f"{qid} · 第 {index}/{len(self.batch_qids)} 题" if index else f"{qid} · 答题中"
        self.qid_badge.configure(text=badge, fg=ACCENT)
        options = [str(item) for item in question.get("options") or []]
        if options:
            options_text = "　".join(f"{chr(ord('A') + i)}. {text}" for i, text in enumerate(options))
            self.stem_label.configure(text=f"{question['stem']}\n{options_text}", fg=FG)
            self.chart_title.configure(text="本题统计 · 选项被选次数")
        else:
            self.stem_label.configure(text=f"{question['stem']}\n（填空题：学生输入文本答案）", fg=FG)
            self.chart_title.configure(text="本题统计 · 答案分布 Top3")
        for label in self.count_labels.values():
            label.configure(text="0" if options else "—")
        self._apply_qtype_layout(self.qtype)
        if self.qtype == messages.Q_FILL:
            self._render_fill_report()

        if qid in self.closed_by_qid:
            self._show_closed_page(qid)
            return
        self.question_closed = False
        self.close_button.configure(state="normal", bg=CARD_ALT)
        if self.batch_deadline_mono:
            self.remaining_ms = max(0, int((self.batch_deadline_mono - time.monotonic()) * 1000))
            self.countdown_anchor = time.monotonic()
        cached = self.stats_by_qid.get(qid)
        if cached:
            self._render_stats(cached)
        else:
            self.submitted_big.configure(text=f"0 / {self.online}")
            self.submitted_label.configure(text=f"submitted 0 / {self.online}")
            self.correct_label.configure(text="判对 0", fg=MUTED)
            self._schedule_redraw()

    def _live_qid_set(self) -> set[str]:
        """当前真正处于 LIVE 的题号集合（单题或整批）。"""
        if self.question_closed:
            return set()
        if self.batch_qids:
            return set(self.batch_qids)
        return {self.current_qid} if self.current_qid else set()

    def _on_stats(self, msg: dict) -> None:
        qid = str(msg.get("qid") or "")
        # 在线人数与在线名单都是全局信息：无论当前在看哪道题、是否有题在答，
        # 都必须随每条 STATS 刷新，否则停留在未发题页时名单会一直是空的。
        self.online = int(msg.get("online", self.online))
        self.online_label.configure(text=str(self.online))
        self._sync_room_count()
        if "online_students" in msg:
            self.online_students = self._norm_roster(msg.get("online_students"))
            # 聊天窗口开着时同步会话列表（学生上下线）
            if self._chat_widgets_ready():
                self._refresh_chat_threads()
        if qid:
            self.stats_by_qid[qid] = msg
        if not qid:
            # 尚无题目：只刷新全局在线数，不覆盖当前题目的页面（已收卷页也不覆盖）
            if self.view_qid:
                if (
                    self.view_qid not in self._live_qid_set()
                    and self.view_qid not in self.closed_by_qid
                ):
                    self.submitted_big.configure(text=f"0 / {self.online}")
                    self.submitted_label.configure(text=f"submitted 0 / {self.online}")
                return
            self._render_stats(msg)
            return
        if qid == self.view_qid:
            self._render_stats(msg)
            return
        # 其他题目的实时统计只进缓存，当前页面保持独立（未发题页面仍是初始状态）
        if self.view_qid not in self._live_qid_set() and self.view_qid not in self.closed_by_qid:
            self.submitted_big.configure(text=f"0 / {self.online}")
            self.submitted_label.configure(text=f"submitted 0 / {self.online}")

    def _render_stats(self, msg: dict) -> None:
        counts = msg.get("counts") or {}
        self.qtype = str(msg.get("qtype") or self.qtype)
        if self.qtype == messages.Q_FILL:
            self.counts = {letter: 0 for letter in ("A", "B", "C", "D")}
        else:
            self.counts = {letter: int(counts.get(letter, 0)) for letter in ("A", "B", "C", "D")}
            for letter, label in self.count_labels.items():
                label.configure(text=str(self.counts[letter]))
        self.submitted = int(msg["submitted"])
        self.correct_count = int(msg.get("correct_count", 0))
        self.submitted_big.configure(text=f"{self.submitted} / {self.online}")
        self.submitted_label.configure(text=f"submitted {self.submitted} / {self.online}")
        self.correct_label.configure(
            text=f"判对 {self.correct_count}", fg=GREEN if self.correct_count else MUTED
        )
        # 在线名单不在这里更新：它是全局信息，统一由 _on_stats 刷新，
        # 避免用某题的历史缓存（可能已过时）覆盖最新名单。
        self.submitted_students = self._norm_roster(msg.get("submitted_students"))
        raw_map = msg.get("answer_students")
        self.answer_students = (
            {
                str(key): [item for item in members if isinstance(item, dict)]
                for key, members in raw_map.items()
                if isinstance(members, list)
            }
            if isinstance(raw_map, dict)
            else {}
        )
        if self.qtype == messages.Q_FILL:
            self.wrong_answers = [
                item for item in msg.get("wrong_answers") or [] if isinstance(item, dict)
            ]
        self._apply_qtype_layout(self.qtype)
        if self.qtype == messages.Q_FILL:
            self._render_fill_report(str(msg.get("qid") or ""))
        self._schedule_redraw()

    @staticmethod
    def _norm_roster(raw) -> list[dict]:
        """把 STATS 里的名单字段收敛为 [{student_id, nickname}]。"""
        if not isinstance(raw, list):
            return []
        roster = []
        for item in raw:
            if not isinstance(item, dict):
                continue
            student_id = str(item.get("student_id") or "")
            if not student_id:
                continue
            roster.append(
                {"student_id": student_id, "nickname": str(item.get("nickname") or student_id)}
            )
        return roster

    def _on_q_closed(self, msg: dict) -> None:
        qid = str(msg["qid"])
        was_live = qid in self._live_qid_set()
        self.closed_by_qid[qid] = msg
        self._set_question_state(qid, "CLOSED")
        if was_live:
            self.question_closed = True
            self.countdown_label.configure(text="已收卷", fg=MUTED)
            self.close_button.configure(state="disabled", bg=CARD_ALT)
            self._set_status(f"{qid} 已收卷", GREEN, ACCENT_DARK)
        if qid == self.view_qid:
            self._render_closed(msg)
        if self.batch_qids:
            self._refresh_batch_closed_state()
        self._refresh_start_button()

    def _render_closed(self, msg: dict) -> None:
        """在当前页面渲染某题的收卷结果（只改页面内容，不动全局倒计时/收卷按钮）。"""
        qid = str(msg["qid"])
        self.view_state = "closed"
        self.qid_badge.configure(text=f"{qid} · 已收卷", fg=MUTED)
        self.correct = str(msg["correct"])
        final = msg.get("final_counts") or {}
        if self.qtype == messages.Q_FILL:
            # fill 的 final_counts 是「归一化答案 → 次数」，没有 A~D 票数
            self.freq = {str(key): int(value) for key, value in final.items()}
            self.counts = {letter: 0 for letter in ("A", "B", "C", "D")}
            for label in self.count_labels.values():
                label.configure(text="—")
            self.hint.configure(text=f"标准答案：{msg['correct']}；判对人数见右上角", fg=GREEN)
        else:
            self.counts = {letter: int(final.get(letter, 0)) for letter in ("A", "B", "C", "D")}
            for letter, label in self.count_labels.items():
                label.configure(text=str(self.counts[letter]))
            self.hint.configure(text=f"正确答案：{msg['correct']}；此后提交会被拒绝", fg=GREEN)
        self._apply_qtype_layout(self.qtype)
        if self.qtype == messages.Q_FILL:
            self._render_fill_report(qid)
        self._schedule_redraw()

    def _show_closed_page(self, qid: str, msg: dict | None = None) -> None:
        """展示某道已收卷题的最终统计，与当前是否有其他题在答互不影响。"""
        msg = msg or self.closed_by_qid.get(qid)
        if msg is None:
            self._show_draft_page(qid)
            return
        self._show_question_preview(qid)
        self.view_state = "closed"
        cached = self.stats_by_qid.get(qid)
        if cached:
            self.submitted = int(cached.get("submitted", 0))
            self.correct_count = int(cached.get("correct_count", 0))
            raw_map = cached.get("answer_students")
            self.answer_students = (
                {
                    str(key): [item for item in members if isinstance(item, dict)]
                    for key, members in raw_map.items()
                    if isinstance(members, list)
                }
                if isinstance(raw_map, dict)
                else {}
            )
            if self.qtype == messages.Q_FILL:
                self.wrong_answers = [
                    item for item in cached.get("wrong_answers") or [] if isinstance(item, dict)
                ]
            self.submitted_students = self._norm_roster(cached.get("submitted_students"))
        else:
            self.submitted = 0
            self.correct_count = 0
            self.answer_students = {}
            self.wrong_answers = []
            self.submitted_students = []
        self.submitted_big.configure(text=f"{self.submitted} / {self.online}")
        self.submitted_label.configure(text=f"submitted {self.submitted} / {self.online}")
        self.correct_label.configure(
            text=f"判对 {self.correct_count}", fg=GREEN if self.correct_count else MUTED
        )
        self._render_closed(msg)

    def _show_restored_closed_page(self, qid: str) -> None:
        """重启后恢复了收卷状态、本地没有 Q_CLOSED 快照时，用缓存统计拼出最终页。"""
        question = next((item for item in self.questions if item.get("qid") == qid), None)
        if question is None:
            return
        cached = self.stats_by_qid.get(qid) or {}
        final_counts = cached.get("counts") or {}
        if str(question.get("qtype")) == messages.Q_FILL and not final_counts:
            raw_map = cached.get("answer_students") or {}
            if isinstance(raw_map, dict):
                final_counts = {
                    str(key): len(members)
                    for key, members in raw_map.items()
                    if isinstance(members, list)
                }
        self._show_closed_page(
            qid,
            {
                "qid": qid,
                "correct": str(question.get("correct") or ""),
                "final_counts": final_counts,
            },
        )

    def _show_draft_page(self, qid: str) -> None:
        """未发题页面：只预览题面与答案，统计区保持初始状态。"""
        self._show_question_preview(qid)
        self.view_state = "draft"
        question = next((item for item in self.questions if item.get("qid") == qid), None)
        qtype = str(question.get("qtype") or messages.Q_SINGLE) if question else messages.Q_SINGLE
        self.qtype = qtype
        self.correct = ""
        self.freq = {}
        self.wrong_answers = []
        self.answer_students = {}
        self.submitted_students = []
        self.submitted = 0
        self.correct_count = 0
        self.counts = {letter: 0 for letter in ("A", "B", "C", "D")}
        self.qid_badge.configure(text=f"{qid} · 未发题", fg=MUTED)
        self.chart_title.configure(
            text="本题统计 · 尚未发题（发题后实时显示）"
            if qtype != messages.Q_FILL
            else "本题统计 · 答案分布（尚未发题）"
        )
        for label in self.count_labels.values():
            label.configure(text="—" if qtype == messages.Q_FILL else "0")
        self._apply_qtype_layout(qtype)
        if qtype == messages.Q_FILL:
            self._render_fill_report(qid, preview=True)
        self.submitted_big.configure(text=f"0 / {self.online}")
        self.submitted_label.configure(text=f"submitted 0 / {self.online}")
        self.correct_label.configure(text="判对 0", fg=MUTED)
        self._schedule_redraw()

    def _refresh_batch_closed_state(self) -> None:
        """批内所有题都收到 Q_CLOSED 后，把大屏切到「整批已结束」。"""
        if not self.batch_qids:
            return
        if any(qid not in self.closed_by_qid for qid in self.batch_qids):
            return
        self.question_closed = True
        self.close_button.configure(state="disabled", bg=CARD_ALT)
        self.countdown_label.configure(text="已收卷", fg=MUTED)
        self.hint.configure(
            text=f"本批 {len(self.batch_qids)} 题已全部收卷：点击题目条可逐题查看最终统计与答案", fg=GREEN
        )
        self._set_status(f"批量收卷完成（{len(self.batch_qids)} 题）", GREEN, ACCENT_DARK)
        self._refresh_start_button()

    def _clear_board(self) -> None:
        """把大屏恢复成「未发题」待命状态（新建课堂 / 进入新房间时用）。"""
        self.current_qid = ""
        self.view_qid = ""
        self.view_state = "idle"
        self.batch_qids = []
        self.stats_by_qid = {}
        self.closed_by_qid = {}
        for item in self.questions:
            item["state"] = "DRAFT"
        self.batch_deadline_mono = 0.0
        self.question_closed = True
        self.correct = ""
        self.qtype = messages.Q_SINGLE
        self.counts = {letter: 0 for letter in ("A", "B", "C", "D")}
        self.freq = {}
        self.wrong_answers = []
        self.answer_students = {}
        self.submitted_students = []
        self.submitted = 0
        self.correct_count = 0
        self.remaining_ms = 0
        self.qid_badge.configure(text="未发题", fg=ACCENT)
        self.chart_title.configure(text="本题统计")
        self.stem_label.configure(
            text="已开启新课堂：选择题目后点击「发题」，题目会实时广播到所有学生端。", fg=MUTED
        )
        self.countdown_label.configure(text="--:--", fg=MUTED)
        self.close_button.configure(state="disabled", bg=CARD_ALT)
        self.submitted_label.configure(text="submitted 0 / 0")
        self.correct_label.configure(text="判对 0", fg=MUTED)
        self.submitted_big.configure(text="0 / 0")
        for label in self.count_labels.values():
            label.configure(text="0")
        self._apply_qtype_layout(messages.Q_SINGLE)
        self._refresh_start_button()
        self._schedule_redraw()

    def _on_room_reset(self, msg: dict) -> None:
        """兼容旧服务端（v1.16 及以前）：把当前房间原地重置。"""
        self._room_prompted = True
        self._clear_board()
        self.online = 0
        self.online_students = []
        self.online_label.configure(text="0")
        self._set_room_state(str(msg.get("room_state") or "IDLE"))
        self.hint.configure(text="当前房间已重置：选择题目后点击「发题」", fg=MUTED)
        self._set_status("已新建课堂", GREEN, ACCENT_DARK)

    def _on_room_created(self, msg: dict) -> None:
        """新建房间：房间建好后教师端立刻切进去（v1.19 起不再有「只建不切」的模式）。"""
        target = str(msg.get("room_id") or "")
        self._creating_room = False
        if not target:
            return
        if target == self.room_id:
            return
        self._room_prompted = True
        self._no_room_prompted = False
        self._clear_board()
        self._switch_room(target, str(msg.get("title") or target))

    # ------------------------------------------------------------------ rooms（v1.18）
    def _sync_room_count(self) -> None:
        """v1.26：把当前房间的在线人数同步到房间下拉框，避免「在线 1 人 / 下拉显示 0 人」。

        ROOM_LIST_RESULT 只在进房时拉一次，之后人数变化不会自动刷新；这里用 STATS 兜住，
        并保留老师正在浏览的下拉选择，避免每条统计都把选择弹回当前房间。
        """
        if not getattr(self, "room_rows", None) or not hasattr(self, "room_pick"):
            return
        changed = False
        for item in self.room_rows:
            if not isinstance(item, dict) or str(item.get("room_id")) != self.room_id:
                continue
            if int(item.get("online") or 0) != self.online:
                item["online"] = self.online
                changed = True
        if not changed:
            return
        previous = self.room_pick.current()
        self._render_rooms()
        if previous >= 0:
            try:
                self.room_pick.current(previous)
            except tk.TclError:
                pass

    def _render_rooms(self) -> None:
        rows = [
            item for item in self.room_rows
            if isinstance(item, dict) and item.get("room_id")
        ]
        self._room_view = rows
        labels = []
        current_index = -1
        for index, room in enumerate(rows):
            rid = str(room.get("room_id"))
            owner_id = str(room.get("owner_id") or "")
            owner = "我建的" if owner_id == self.teacher_id else (str(room.get("owner_name") or "") or "公共")
            labels.append(
                f"{rid}「{room.get('title') or rid}」· {owner} · {int(room.get('online') or 0)} 人"
            )
            if rid == self.room_id:
                current_index = index
        self.room_pick.configure(values=labels)
        if current_index >= 0:
            self.room_pick.current(current_index)
        else:
            self.room_pick.set("")

    def _enter_picked_room(self) -> None:
        index = self.room_pick.current()
        rows = getattr(self, "_room_view", [])
        if index < 0 or index >= len(rows):
            return
        target = str(rows[index].get("room_id") or "")
        if not target or target == self.room_id:
            return
        if self.current_qid and not self.question_closed:
            self._set_status("请先收卷当前题目，再切换课堂", RED, "#3d1220")
            return
        self._clear_board()
        self._switch_room(target, str(rows[index].get("title") or target))

    def _next_room_id(self) -> str:
        # 未加入房间时以默认房间号为前缀（demo-room-2…），保持房间号好读
        base = self.room_id or self.default_room_id or "room"
        root = re.sub(r"-\d+$", "", base)[:56] or "room"
        existing = {str(item.get("room_id") or "") for item in self.room_rows}
        for index in range(2, 500):
            candidate = f"{root}-{index}"
            if candidate not in existing:
                return candidate
        return f"room-{int(time.time()) % 100000}"

    def _create_room(self) -> None:
        name = simpledialog.askstring(
            "新建房间", "课堂名称（留空则用房间号当名称）：", parent=self.root
        )
        if name is None:
            return
        target = self._next_room_id()
        title = (name.strip()[:64] or target)
        # token/owner_* 只在「未加入任何房间」时被服务端采用（零房间引导建房），
        # 已加入房间时服务端按会话身份判定，这些字段被忽略。
        msg = messages.make(
            messages.ROOM_CREATE,
            target,
            title=title,
            token=self.join_token,
            owner_id=self.teacher_id,
            owner_name="老师",
        )
        if self.client.send(msg):
            self._creating_room = True
            self.hint.configure(
                text=f"正在创建课堂「{title}」（房间 {target}）…创建后会自动进入", fg=MUTED
            )
        else:
            self._set_status("新建房间请求发送失败", RED, "#3d1220")

    def _delete_room(self) -> None:
        target = self.room_id
        if not target:
            self._set_status("当前没有房间可删除", YELLOW, "#3a2f07")
            return
        if not messagebox.askyesno(
            "删除房间",
            f"确认删除课堂 {target} 吗？\n房间会被归档，房间里的学生会自动退出；"
            "删除后如果没有任何房间，需要新建一间才能继续上课。\n"
            "内置房间也可以删除；只有别人创建的房间不能删。",
            parent=self.root,
        ):
            return
        if self.client.send(messages.make(messages.ROOM_CLOSE, target)):
            self.hint.configure(text=f"正在删除课堂 {target}…", fg=MUTED)
        else:
            self._set_status("删除房间请求发送失败", RED, "#3d1220")

    def _on_room_closed_event(self, msg: dict) -> None:
        target = str(msg.get("room_id") or "")
        if target and target == self.room_id:
            self._clear_board()
            self._enter_lobby_mode(f"课堂 {target} 已删除：请新建房间或进入其它房间")
            return
        if target:
            self._set_status(f"课堂 {target} 已删除", MUTED, CARD_ALT)
            if self.room_id:
                self.client.send(messages.make(messages.ROOM_LIST, self.room_id))
            else:
                self.client.send(messages.make(messages.ROOM_LIST, self.default_room_id))

    def _on_q_defined(self, msg: dict) -> None:
        """服务端已保存题目：新建时分配题号，编辑时沿用原题号；本地同步题目条。"""
        qid = str(msg.get("qid") or "")
        existed = any(str(item.get("qid")) == qid for item in self.questions)
        changed = self._upsert_questions([msg])
        if not changed:
            return
        qid = changed[0]
        self._rebuild_question_buttons()
        self._select_question(qid)
        text = (
            f"{qid} 已保存修改：点击「发题」即可广播给学生"
            if existed
            else f"自定义题目 {qid} 已上传：点击「发题」即可广播给学生"
        )
        self.hint.configure(text=text, fg=GREEN)
        self._set_status(f"已保存 {qid}", GREEN, ACCENT_DARK)

    def _on_q_removed(self, msg: dict) -> None:
        qid = str(msg.get("qid") or "")
        if not qid:
            return
        remaining = [item for item in self.questions if str(item.get("qid")) != qid]
        if len(remaining) == len(self.questions):
            return
        self.questions = remaining
        self._rebuild_question_buttons()
        self.hint.configure(text=f"题目 {qid} 已删除（作答记录仍保留在归档中）", fg=YELLOW)
        self._set_status(f"已删除 {qid}", YELLOW, "#3d2f12")

    def _prompt_room_choice(self, last_qid: str) -> None:
        """教师端加入后的一次性询问：延续上次课堂，或归档旧记录后新建。"""
        if not self.root.winfo_exists():
            return
        win = tk.Toplevel(self.root)
        win.title("选择课堂模式")
        win.configure(bg=CARD)
        win.transient(self.root)
        win.resizable(False, False)
        win.grab_set()

        body = tk.Frame(win, bg=CARD, padx=26, pady=22)
        body.pack(fill="both", expand=True)
        tk.Label(body, text="检测到上次课堂记录", bg=CARD, fg=FG, font=FONT_LABEL).pack(anchor="w")
        detail = f"上次进行到 {last_qid}。" if last_qid else "上次课堂已有发题/收卷记录。"
        tk.Label(
            body,
            text=f"{detail}要延续上次房间的提交与统计，还是另开一个新课堂？"
            "（新课堂是新房间：本房间与在线学生保留，学生需退出后重新加入）",
            bg=CARD,
            fg=MUTED,
            font=FONT_UI,
            wraplength=400,
            justify="left",
        ).pack(anchor="w", pady=(8, 20))

        row = tk.Frame(body, bg=CARD)
        row.pack(fill="x")

        def choose_continue() -> None:
            win.destroy()
            self.hint.configure(text="已延续上次课堂记录", fg=MUTED)

        def choose_new() -> None:
            win.destroy()
            # v1.19：统一走「新建房间」（建好后自动进入新房间）
            self._create_room()

        tk.Button(
            row,
            text="延续上次课堂",
            command=choose_continue,
            bg=ACCENT,
            fg=ACCENT_DARK,
            activebackground="#7adcf7",
            activeforeground=ACCENT_DARK,
            relief="flat",
            font=FONT_UI,
            padx=16,
            pady=8,
            cursor="hand2",
        ).pack(side="left")
        tk.Button(
            row,
            text="新建房间",
            command=choose_new,
            bg=CARD_ALT,
            fg=FG,
            activebackground="#2b4264",
            activeforeground=FG,
            relief="flat",
            font=FONT_UI,
            padx=16,
            pady=8,
            cursor="hand2",
        ).pack(side="left", padx=(12, 0))
        win.protocol("WM_DELETE_WINDOW", choose_continue)

        win.update_idletasks()
        width, height = 480, win.winfo_reqheight()
        x = self.root.winfo_rootx() + max(0, (self.root.winfo_width() - width) // 2)
        y = self.root.winfo_rooty() + max(0, (self.root.winfo_height() - height) // 2)
        win.geometry(f"{width}x{height}+{x}+{y}")

    def _set_room_state(self, state: str) -> None:
        labels = {"IDLE": "空闲（可发题）", "ACTIVE": "答题中", "CLOSED": "已结束"}
        self.room_state_label.configure(text=f"房间状态 {state} · {labels.get(state, state)}")

    def _set_status(self, text: str, fg: str, bg: str) -> None:
        self.status.configure(text=text, fg=fg, bg=bg)

    def _update_countdown(self) -> None:
        if not self.current_qid or self.question_closed:
            return
        elapsed_ms = int((time.monotonic() - self.countdown_anchor) * 1000)
        remaining = self.remaining_ms - elapsed_ms
        if remaining <= 0:
            self.countdown_label.configure(text="已截止", fg=MUTED)
            return
        minutes, seconds = divmod(remaining // 1000, 60)
        color = YELLOW if remaining > 10_000 else RED
        self.countdown_label.configure(text=f"{minutes:02d}:{seconds:02d}", fg=color)

    # ------------------------------------------------------------------ actions
    def _select_question(self, qid: str, silent: bool = False) -> None:
        self.selected_qid = qid
        self.view_qid = qid
        for item, button in self.qid_buttons.items():
            selected = item == qid
            button.configure(bg=ACCENT if selected else CARD_ALT, fg=ACCENT_DARK if selected else FG)
        # 界面尚未构建完（启动时重建题目条）只记录选择，避免访问未创建的控件
        if not hasattr(self, "stem_label"):
            return
        self._refresh_start_button()
        if qid in self._live_qid_set() or self._question_state(qid) == "LIVE":
            self._show_live_question(qid)
            if not silent:
                if self.batch_qids:
                    self.hint.configure(
                        text=(
                            f"正在查看批内第 {self.batch_qids.index(qid) + 1} 题："
                            "点「收卷」会结束整批"
                        ),
                        fg=MUTED,
                    )
                else:
                    self.hint.configure(
                        text=f"{qid} 正在答题：点击 A~D 卡片或柱子可查看作答学生", fg=MUTED
                    )
            return
        if qid in self.closed_by_qid:
            self._show_closed_page(qid)
            if not silent:
                self.hint.configure(
                    text=f"{qid} 已收卷：展示该题最终统计与答案；如需重发请先「新建课堂」", fg=MUTED
                )
            return
        if self._question_state(qid) == "CLOSED":
            # 重启后服务端恢复了收卷状态、本地没有 Q_CLOSED 快照
            self._show_restored_closed_page(qid)
            if not silent:
                self.hint.configure(
                    text=f"{qid} 已收卷：如需重新发题请先「新建课堂」", fg=YELLOW
                )
            return
        # 未发题：显示独立初始页面，不沿用其他题目的统计
        self._show_draft_page(qid)
        if not silent:
            self.hint.configure(text=f"{qid} 尚未发题：预览题干与答案，点击「发题」广播", fg=MUTED)

    def _show_question_preview(self, qid: str) -> None:
        """展示该题题干、选项与正确答案（仅教师端可见），并把统计区恢复为初始状态。"""
        question = next((item for item in self.questions if item.get("qid") == qid), None)
        if question is None:
            return
        qtype = str(question.get("qtype") or messages.Q_SINGLE)
        type_label = {
            messages.Q_SINGLE: "单选",
            messages.Q_MULTI: "多选",
            messages.Q_FILL: "填空",
        }.get(qtype, "单选")
        lines = [f"{qid} · {type_label} · {int(question.get('duration_s') or 0)} 秒", str(question["stem"])]

        options = [str(item) for item in question.get("options") or []]
        correct = str(question.get("correct") or "")
        correct_keys = {part for part in correct.replace("，", ",").split(",") if part}
        for index, text in enumerate(options):
            letter = chr(ord("A") + index)
            mark = "　← 正确答案" if letter in correct_keys else ""
            lines.append(f"{letter}. {text}{mark}")

        if qtype == messages.Q_FILL:
            accepted = [str(item) for item in question.get("accept") or [] if str(item)]
            answer_text = " / ".join(accepted) if accepted else correct
            lines.append(f"可接受答案：{answer_text}")
        else:
            lines.append(f"正确答案：{correct}")

        self.stem_label.configure(text="\n".join(lines), fg=FG)
        self.qtype = qtype
        self._apply_qtype_layout(qtype)
        self.counts = {letter: 0 for letter in ("A", "B", "C", "D")}
        for label in self.count_labels.values():
            label.configure(text="—" if qtype == messages.Q_FILL else "0")
        if qtype == messages.Q_FILL:
            self._render_fill_report(qid, preview=True)
        self._schedule_redraw()

    def _open_upload_dialog(self) -> None:
        self._open_question_form(None)

    def _edit_selected_question(self) -> None:
        if not self.selected_qid:
            self.hint.configure(text="请先选择要编辑的题目", fg=YELLOW)
            return
        self._open_question_form(self.selected_qid)

    def _delete_selected_question(self) -> None:
        if not self.selected_qid:
            self.hint.configure(text="请先选择要删除的题目", fg=YELLOW)
            return
        if not self.client.is_connected:
            self._set_status("未连接服务端", RED, "#3d1220")
            return
        qid = self.selected_qid
        if not messagebox.askyesno(
            "删除题目",
            f"确认删除题目 {qid}？\n"
            "已发题/已收卷的题目不能删除；删除后不会自动恢复（归档中的作答记录保留）。",
            parent=self.root,
        ):
            return
        if self.client.send(messages.make(messages.Q_DELETE, self.room_id, qid=qid)):
            self.hint.configure(text=f"已提交删除 {qid}，等待服务端确认…", fg=MUTED)
        else:
            messagebox.showerror("删除失败", "发送失败，请检查服务器连接后重试", parent=self.root)

    def _open_question_form(self, edit_qid: str | None = None) -> None:
        """上传新题或编辑既有题目：表单字段一致，编辑时预填并沿用 qid。"""
        editing = None
        if edit_qid:
            editing = next(
                (item for item in self.questions if item.get("qid") == edit_qid), None
            )
            if editing is None:
                self.hint.configure(text=f"题目 {edit_qid} 已不在列表中，请刷新后重试", fg=YELLOW)
                return
        if not self.client.is_connected:
            self._set_status("未连接服务端", RED, "#3d1220")
            return
        win = tk.Toplevel(self.root)
        win.title("编辑题目" if editing else "上传自定义题目")
        win.configure(bg=BG)
        win.transient(self.root)
        win.grab_set()
        win.resizable(False, False)

        body = tk.Frame(win, bg=CARD, padx=24, pady=20)
        body.pack(fill="both", expand=True, padx=14, pady=14)
        body.grid_columnconfigure(1, weight=1)

        tk.Label(
            body,
            text=f"编辑题目 {editing['qid']}" if editing else "上传自定义题目",
            bg=CARD,
            fg=FG,
            font=FONT_LABEL,
        ).grid(row=0, column=0, columnspan=2, sticky="w")
        tk.Label(
            body,
            text=(
                "保存后立即生效；已发题/已收卷的题目不能修改。"
                if editing
                else "上传后加入题目条；发题、收卷、统计、答案下钻与内置 Q1~Q5 完全一致。"
            ),
            bg=CARD,
            fg=MUTED,
            font=("Microsoft YaHei UI", 11),
            justify="left",
            wraplength=480,
        ).grid(row=1, column=0, columnspan=2, sticky="w", pady=(4, 12))

        tk.Label(body, text="题型", bg=CARD, fg=MUTED, font=FONT_UI).grid(
            row=2, column=0, sticky="nw", pady=6
        )
        type_row = tk.Frame(body, bg=CARD)
        type_row.grid(row=2, column=1, sticky="w", pady=6)
        type_var = tk.StringVar(value=messages.Q_SINGLE)

        tk.Label(body, text="题干", bg=CARD, fg=MUTED, font=FONT_UI).grid(
            row=3, column=0, sticky="nw", pady=6
        )
        stem_text = tk.Text(
            body,
            height=3,
            width=46,
            bg=CARD_ALT,
            fg=FG,
            insertbackground=FG,
            relief="flat",
            font=FONT_UI,
            wrap="word",
            padx=8,
            pady=6,
        )
        stem_text.grid(row=3, column=1, sticky="ew", pady=6)

        options_frame = tk.Frame(body, bg=CARD)
        options_frame.grid(row=4, column=0, columnspan=2, sticky="ew", pady=(4, 0))
        options_frame.grid_columnconfigure(1, weight=1)
        tk.Label(
            options_frame,
            text="选项与正确答案（至少 2 项；单选只能勾 1 个）",
            bg=CARD,
            fg=MUTED,
            font=("Microsoft YaHei UI", 11),
        ).grid(row=0, column=0, columnspan=3, sticky="w")
        entries: list[tk.Entry] = []
        correct_vars: list[tk.BooleanVar] = []

        def on_pick(index: int) -> None:
            if type_var.get() == messages.Q_SINGLE and correct_vars[index].get():
                for other, var in enumerate(correct_vars):
                    if other != index:
                        var.set(False)

        for idx in range(4):
            tk.Label(
                options_frame, text=chr(ord("A") + idx), bg=CARD, fg=ACCENT, font=FONT_UI
            ).grid(row=idx + 1, column=0, sticky="w", pady=3, padx=(0, 6))
            entry = tk.Entry(
                options_frame,
                bg=CARD_ALT,
                fg=FG,
                insertbackground=FG,
                relief="flat",
                font=FONT_UI,
            )
            entry.grid(row=idx + 1, column=1, sticky="ew", pady=3, ipady=4)
            var = tk.BooleanVar(value=False)
            tk.Checkbutton(
                options_frame,
                text="正确",
                variable=var,
                command=lambda i=idx: on_pick(i),
                bg=CARD,
                fg=MUTED,
                selectcolor=CARD_ALT,
                activebackground=CARD,
                activeforeground=FG,
                font=("Microsoft YaHei UI", 11),
                cursor="hand2",
            ).grid(row=idx + 1, column=2, padx=(10, 0))
            entries.append(entry)
            correct_vars.append(var)

        fill_frame = tk.Frame(body, bg=CARD)
        fill_frame.grid(row=4, column=0, columnspan=2, sticky="ew", pady=(4, 0))
        tk.Label(
            fill_frame,
            text="可接受答案（每行一个，第一行为标准答案；最多 8 条）",
            bg=CARD,
            fg=MUTED,
            font=("Microsoft YaHei UI", 11),
        ).pack(anchor="w")
        accept_text = tk.Text(
            fill_frame,
            height=3,
            bg=CARD_ALT,
            fg=FG,
            insertbackground=FG,
            relief="flat",
            font=FONT_UI,
            wrap="word",
            padx=8,
            pady=6,
        )
        accept_text.pack(fill="x", pady=(4, 0))
        tk.Label(
            fill_frame,
            text="判定忽略大小写与空格；学生输入任一答案即判对。",
            bg=CARD,
            fg=MUTED,
            font=("Microsoft YaHei UI", 11),
        ).pack(anchor="w", pady=(2, 0))

        tk.Label(body, text="时长", bg=CARD, fg=MUTED, font=FONT_UI).grid(
            row=5, column=0, sticky="w", pady=(12, 0)
        )
        duration_row = tk.Frame(body, bg=CARD)
        duration_row.grid(row=5, column=1, sticky="w", pady=(12, 0))
        duration_var = tk.StringVar(value="60")
        tk.Entry(
            duration_row,
            textvariable=duration_var,
            width=6,
            bg=CARD_ALT,
            fg=FG,
            insertbackground=FG,
            relief="flat",
            font=FONT_UI,
            justify="center",
        ).pack(side="left", ipady=4)
        tk.Label(
            duration_row, text="秒（1~3600）", bg=CARD, fg=MUTED, font=("Microsoft YaHei UI", 11)
        ).pack(side="left", padx=(8, 0))

        footer = tk.Frame(body, bg=CARD)
        footer.grid(row=6, column=0, columnspan=2, sticky="e", pady=(18, 0))

        def sync_type(*_args) -> None:
            if type_var.get() == messages.Q_FILL:
                options_frame.grid_remove()
                fill_frame.grid()
            else:
                fill_frame.grid_remove()
                options_frame.grid()

        def submit() -> None:
            qtype = type_var.get()
            stem = stem_text.get("1.0", "end").strip()
            if not stem:
                messagebox.showerror("无法上传", "请填写题干", parent=win)
                return
            if len(stem) > 300:
                # 服务端 messages 层限制 300 字（超出回 1009），这里先做字段级提示
                messagebox.showerror("无法上传", "题干最多 300 字，请精简后再提交", parent=win)
                return
            try:
                duration = int(duration_var.get().strip())
            except ValueError:
                duration = 0
            if not 1 <= duration <= 3600:
                messagebox.showerror("无法上传", "时长需为 1~3600 秒的整数", parent=win)
                return

            accepts: list[str] = []
            if qtype == messages.Q_FILL:
                accepts = [
                    line.strip()
                    for line in accept_text.get("1.0", "end").splitlines()
                    if line.strip()
                ]
                if not accepts:
                    messagebox.showerror("无法上传", "请至少填写 1 条可接受答案", parent=win)
                    return
                if len(accepts) > 8:
                    messagebox.showerror("无法上传", "可接受答案最多 8 条", parent=win)
                    return
                options: list[str] = []
                correct = accepts[0]
            else:
                raw = [entry.get().strip() for entry in entries]
                kept = [index for index, text in enumerate(raw) if text]
                if len(kept) < 2:
                    messagebox.showerror("无法上传", "请至少填写 2 个选项", parent=win)
                    return
                checked = [index for index, var in enumerate(correct_vars) if var.get()]
                if not checked:
                    messagebox.showerror("无法上传", "请勾选正确答案", parent=win)
                    return
                if qtype == messages.Q_SINGLE and len(checked) > 1:
                    messagebox.showerror("无法上传", "单选题只能勾选 1 个正确答案", parent=win)
                    return
                for index in checked:
                    if not raw[index]:
                        messagebox.showerror(
                            "无法上传", f"选项 {chr(ord('A') + index)} 勾选为正确但内容为空", parent=win
                        )
                        return
                letter_map = {chr(ord("A") + index): chr(ord("A") + new) for new, index in enumerate(kept)}
                options = [raw[index] for index in kept]
                correct = ",".join(sorted(letter_map[chr(ord("A") + index)] for index in checked))

            fields = {
                "qtype": qtype,
                "stem": stem,
                "options": options,
                "correct": correct,
                "accept": accepts,
                "duration_s": duration,
            }
            if editing:
                fields["qid"] = editing["qid"]
            payload = messages.make(messages.Q_DEFINE, self.room_id, **fields)
            if self.client.send(payload):
                win.destroy()
                self.hint.configure(
                    text=(
                        f"已提交 {editing['qid']} 的修改，等待服务端确认…"
                        if editing
                        else "自定义题目已提交，等待服务端分配题号…"
                    ),
                    fg=MUTED,
                )
            else:
                messagebox.showerror("上传失败", "发送失败，请检查服务器连接后重试", parent=win)

        tk.Button(
            footer,
            text="取消",
            command=win.destroy,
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
        tk.Button(
            footer,
            text="保存修改" if editing else "上传并加入题目",
            command=submit,
            bg=ACCENT,
            fg=ACCENT_DARK,
            activebackground="#7adcf7",
            activeforeground=ACCENT_DARK,
            relief="flat",
            font=FONT_LABEL,
            padx=16,
            pady=6,
            cursor="hand2",
        ).pack(side="right", padx=(0, 10))

        for value, label in (
            (messages.Q_SINGLE, "单选"),
            (messages.Q_MULTI, "多选"),
            (messages.Q_FILL, "填空"),
        ):
            tk.Radiobutton(
                type_row,
                text=label,
                value=value,
                variable=type_var,
                command=sync_type,
                bg=CARD,
                fg=FG,
                selectcolor=CARD_ALT,
                activebackground=CARD,
                activeforeground=ACCENT,
                font=FONT_UI,
                cursor="hand2",
            ).pack(side="left", padx=(0, 14))

        if editing:
            type_var.set(str(editing.get("qtype") or messages.Q_SINGLE))
            stem_text.insert("1.0", str(editing.get("stem") or ""))
            preset_options = [str(item) for item in editing.get("options") or []]
            for index, entry in enumerate(entries):
                if index < len(preset_options):
                    entry.insert(0, preset_options[index])
            preset_correct = {
                part.strip().upper()
                for part in str(editing.get("correct") or "").split(",")
                if part.strip()
            }
            for index, var in enumerate(correct_vars):
                var.set(chr(ord("A") + index) in preset_correct)
            accept_text.insert(
                "1.0", "\n".join(str(item) for item in editing.get("accept") or [])
            )
            duration_var.set(str(int(editing.get("duration_s") or 60)))

        sync_type()
        win.bind("<Escape>", lambda _event: win.destroy())
        win.update_idletasks()
        width = 580
        height = win.winfo_reqheight()
        x = self.root.winfo_rootx() + max(0, (self.root.winfo_width() - width) // 2)
        y = self.root.winfo_rooty() + max(0, (self.root.winfo_height() - height) // 2)
        win.geometry(f"{width}x{height}+{x}+{y}")

    def _open_batch_dialog(self) -> None:
        """批量发题：勾选多道题 + 一个总时长，学生按顺序作答。"""
        if not self.client.is_connected:
            self._set_status("未连接服务端", RED, "#3d1220")
            return
        if self.current_qid and not self.question_closed:
            self.hint.configure(text="请先收卷当前题目，再批量发题", fg=YELLOW)
            return
        if not self.questions:
            self.hint.configure(text="没有可发的题目：请先上传自定义题目", fg=YELLOW)
            return
        draft_questions = [
            question
            for question in self.questions
            if str(question.get("state") or "DRAFT").upper() == "DRAFT"
        ]
        if not draft_questions:
            self.hint.configure(
                text="没有未发题可批量发送：已收卷的题请先「新建课堂」", fg=YELLOW
            )
            return

        win = tk.Toplevel(self.root)
        win.title("批量发题")
        win.configure(bg=BG)
        win.transient(self.root)
        win.grab_set()
        win.resizable(False, False)

        body = tk.Frame(win, bg=CARD, padx=24, pady=20)
        body.pack(fill="both", expand=True, padx=14, pady=14)
        tk.Label(body, text="批量发题", bg=CARD, fg=FG, font=FONT_LABEL).pack(anchor="w")
        tk.Label(
            body,
            text="勾选要发送的题目（按下方顺序依次作答）；整批共用一个总时长。",
            bg=CARD,
            fg=MUTED,
            font=FONT_UI,
            anchor="w",
            justify="left",
            wraplength=420,
        ).pack(anchor="w", pady=(4, 10))

        list_holder = tk.Frame(body, bg=BG)
        list_holder.pack(fill="both", expand=True)
        list_canvas = tk.Canvas(list_holder, bg=BG, height=220, highlightthickness=0)
        list_canvas.pack(side="left", fill="both", expand=True)
        list_scroll = tk.Scrollbar(
            list_holder,
            orient="vertical",
            command=list_canvas.yview,
            relief="flat",
            borderwidth=0,
            highlightthickness=0,
        )
        list_scroll.pack(side="right", fill="y")
        list_canvas.configure(yscrollcommand=list_scroll.set)
        list_inner = tk.Frame(list_canvas, bg=BG)
        list_canvas.create_window((0, 0), window=list_inner, anchor="nw")
        list_inner.bind(
            "<Configure>",
            lambda _event: list_canvas.configure(scrollregion=list_canvas.bbox("all")),
        )

        checks: list[tuple[str, tk.BooleanVar]] = []
        for question in draft_questions:
            qid = str(question["qid"])
            qtype = str(question.get("qtype") or messages.Q_SINGLE)
            type_label = {
                messages.Q_SINGLE: "单选",
                messages.Q_MULTI: "多选",
                messages.Q_FILL: "填空",
            }.get(qtype, "单选")
            stem = str(question.get("stem") or "")
            if len(stem) > 26:
                stem = stem[:26] + "…"
            var = tk.BooleanVar(value=False)
            tk.Checkbutton(
                list_inner,
                text=f"{qid} · {type_label} · {stem}",
                variable=var,
                bg=BG,
                fg=FG,
                selectcolor=CARD_ALT,
                activebackground=BG,
                activeforeground=ACCENT,
                highlightthickness=0,
                bd=0,
                anchor="w",
                justify="left",
                font=FONT_UI,
                cursor="hand2",
                padx=6,
                pady=4,
            ).pack(fill="x", anchor="w")
            checks.append((qid, var))

        duration_row = tk.Frame(body, bg=CARD)
        duration_row.pack(fill="x", pady=(12, 0))
        tk.Label(duration_row, text="本批总时长", bg=CARD, fg=MUTED, font=FONT_UI).pack(side="left")
        duration_var = tk.StringVar(value="120")
        tk.Entry(
            duration_row,
            textvariable=duration_var,
            width=6,
            bg=CARD_ALT,
            fg=FG,
            insertbackground=FG,
            relief="flat",
            font=FONT_UI,
            justify="center",
        ).pack(side="left", padx=(10, 6), ipady=4)
        tk.Label(
            duration_row, text="秒（1~3600，整批共用）", bg=CARD, fg=MUTED, font=("Microsoft YaHei UI", 11)
        ).pack(side="left")

        def start() -> None:
            qids = [qid for qid, var in checks if var.get()]
            if not qids:
                messagebox.showerror("无法发题", "请至少勾选 1 道题目", parent=win)
                return
            if len(qids) > 20:
                messagebox.showerror("无法发题", "一次最多发送 20 道题目", parent=win)
                return
            try:
                duration = int(duration_var.get().strip())
            except ValueError:
                duration = 0
            if not 1 <= duration <= 3600:
                messagebox.showerror("无法发题", "总时长需为 1~3600 秒的整数", parent=win)
                return
            payload = messages.make(
                messages.Q_BATCH, self.room_id, qids=qids, duration_s=duration
            )
            if self.client.send(payload):
                win.destroy()
                self.hint.configure(
                    text=f"已发送批量发题 {len(qids)} 道（{'、'.join(qids)}），总时长 {duration} 秒",
                    fg=MUTED,
                )
            else:
                messagebox.showerror("发题失败", "发送失败，请检查服务器连接后重试", parent=win)

        footer = tk.Frame(body, bg=CARD)
        footer.pack(fill="x", pady=(16, 0))
        tk.Button(
            footer,
            text="取消",
            command=win.destroy,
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
        tk.Button(
            footer,
            text="批量发题",
            command=start,
            bg=ACCENT,
            fg=ACCENT_DARK,
            activebackground="#7adcf7",
            activeforeground=ACCENT_DARK,
            relief="flat",
            font=FONT_LABEL,
            padx=16,
            pady=6,
            cursor="hand2",
        ).pack(side="right", padx=(0, 10))

        win.bind("<Escape>", lambda _event: win.destroy())
        win.update_idletasks()
        width = 480
        height = win.winfo_reqheight()
        x = self.root.winfo_rootx() + max(0, (self.root.winfo_width() - width) // 2)
        y = self.root.winfo_rooty() + max(0, (self.root.winfo_height() - height) // 2)
        win.geometry(f"{width}x{height}+{x}+{y}")

    def _send_start(self) -> None:
        """发题前选择本次答题时长（默认沿用题目配置）。"""
        if not self.client.is_connected:
            self._set_status("未连接服务端", RED, "#3d1220")
            return
        qid = self.selected_qid
        if not qid:
            self.hint.configure(text="没有可发的题目：请先上传自定义题目", fg=YELLOW)
            return
        question = next((item for item in self.questions if item.get("qid") == qid), None)
        if question is None:
            self.hint.configure(text=f"题目 {qid} 不在当前列表中，请刷新后重试", fg=YELLOW)
            return
        state = str(question.get("state") or "DRAFT").upper()
        if state == "CLOSED":
            self.hint.configure(
                text=f"{qid} 已收卷，不能重复发题；如需重发请先「新建课堂」", fg=YELLOW
            )
            return
        if state == "LIVE" or (self.current_qid and not self.question_closed):
            self.hint.configure(text="已有题目在答题中，请先收卷后再发题", fg=YELLOW)
            return

        type_label = {
            messages.Q_SINGLE: "单选",
            messages.Q_MULTI: "多选",
            messages.Q_FILL: "填空",
        }.get(str(question.get("qtype")), "单选")
        win = tk.Toplevel(self.root)
        win.title("发题设置")
        win.configure(bg=BG)
        win.transient(self.root)
        win.grab_set()
        win.resizable(False, False)

        body = tk.Frame(win, bg=CARD, padx=24, pady=20)
        body.pack(fill="both", expand=True, padx=14, pady=14)
        tk.Label(
            body, text=f"发题 · {qid}", bg=CARD, fg=FG, font=FONT_LABEL
        ).pack(anchor="w")
        tk.Label(
            body,
            text=f"{type_label} · {str(question.get('stem') or '')[:40]}",
            bg=CARD,
            fg=MUTED,
            font=FONT_UI,
            anchor="w",
            justify="left",
            wraplength=360,
        ).pack(anchor="w", pady=(4, 14))

        row = tk.Frame(body, bg=CARD)
        row.pack(anchor="w")
        tk.Label(row, text="本次答题时长", bg=CARD, fg=MUTED, font=FONT_UI).pack(side="left")
        duration_var = tk.StringVar(value=str(int(question.get("duration_s") or 60)))
        tk.Entry(
            row,
            textvariable=duration_var,
            width=6,
            bg=CARD_ALT,
            fg=FG,
            insertbackground=FG,
            relief="flat",
            font=FONT_UI,
            justify="center",
        ).pack(side="left", padx=(10, 6), ipady=4)
        tk.Label(row, text="秒（1~3600）", bg=CARD, fg=MUTED, font=("Microsoft YaHei UI", 11)).pack(
            side="left"
        )
        tk.Label(
            body,
            text="仅影响本次发题；下次发题默认沿用本次选择。",
            bg=CARD,
            fg=MUTED,
            font=("Microsoft YaHei UI", 11),
        ).pack(anchor="w", pady=(6, 0))

        def start() -> None:
            try:
                duration = int(duration_var.get().strip())
            except ValueError:
                duration = 0
            if not 1 <= duration <= 3600:
                messagebox.showerror("无法发题", "时长需为 1~3600 秒的整数", parent=win)
                return
            # 本地面板同步本次时长，下次发题弹窗按此预填
            question["duration_s"] = duration
            payload = messages.make(
                messages.Q_START, self.room_id, qid=qid, duration_s=duration
            )
            if self.client.send(payload):
                win.destroy()
                self.hint.configure(
                    text=f"已发送 {qid}（{duration} 秒），等待服务端广播", fg=MUTED
                )
            else:
                messagebox.showerror("发题失败", "发送失败，请检查服务器连接后重试", parent=win)

        footer = tk.Frame(body, bg=CARD)
        footer.pack(fill="x", pady=(18, 0))
        tk.Button(
            footer,
            text="取消",
            command=win.destroy,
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
        tk.Button(
            footer,
            text="开始发题",
            command=start,
            bg=ACCENT,
            fg=ACCENT_DARK,
            activebackground="#7adcf7",
            activeforeground=ACCENT_DARK,
            relief="flat",
            font=FONT_LABEL,
            padx=16,
            pady=6,
            cursor="hand2",
        ).pack(side="right", padx=(0, 10))

        win.bind("<Return>", lambda _event: start())
        win.bind("<Escape>", lambda _event: win.destroy())
        win.update_idletasks()
        width = 420
        height = win.winfo_reqheight()
        x = self.root.winfo_rootx() + max(0, (self.root.winfo_width() - width) // 2)
        y = self.root.winfo_rooty() + max(0, (self.root.winfo_height() - height) // 2)
        win.geometry(f"{width}x{height}+{x}+{y}")

    def _send_close(self) -> None:
        if not self.current_qid:
            return
        closing_batch = bool(self.batch_qids) and self.current_qid in self.batch_qids
        # G3：收卷不可逆，必须二次确认，避免误点导致学生无法再提交
        prompt = (
            f"确认收卷本批 {len(self.batch_qids)} 道题（{'、'.join(self.batch_qids)}）吗？"
            "\n收卷后学生将无法再提交，且不能撤销。"
            if closing_batch
            else f"确认收卷 {self.current_qid} 吗？\n收卷后学生将无法再提交，且不能撤销。"
        )
        if not messagebox.askyesno("确认收卷", prompt, parent=self.root):
            self.hint.configure(text=f"已取消收卷 {self.current_qid}", fg=MUTED)
            return
        if self.client.send(messages.make(messages.Q_CLOSE, self.room_id, qid=self.current_qid)):
            text = (
                f"已发送整批收卷（{len(self.batch_qids)} 题）"
                if closing_batch
                else f"已发送 Q_CLOSE {self.current_qid}"
            )
            self.hint.configure(text=text, fg=MUTED)

    def _on_close(self) -> None:
        # v1.19：关闭教师端 = 退出当前房间（TCP 一断服务端立即判 DEAD，学生端提示老师不在线），
        # 同时记住所在的房间，下次打开直接回到这里。
        if self.room_id:
            save_last_room(self.room_id)
        self.client.close()
        self.root.destroy()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ClassLive 老师端")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG))
    parser.add_argument("--teacher-id", default="", help="教师账号（默认取 config.teacher.id，再兜底 T01）")
    parser.add_argument(
        "--room", default="", help="房间标识（默认取上次所在房间，其次 config.room.room_id）"
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    config = load_config(args.config)
    root = tk.Tk()
    TeacherApp(root, config, teacher_id=args.teacher_id or None, room_id=args.room or None)
    root.mainloop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
