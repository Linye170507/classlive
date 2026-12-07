"""学生端窗口（M2）：连接 + JOIN + 接收题目 + 作答 + 提交四态反馈。

信息层级：题干 → 选项 → 提交状态 → 操作按钮。
四态：SUBMIT_ACK（已计票）/ SUBMIT_DUP（已计过一次）/ ERROR 1004（已收卷）/ ERROR 1005（已截止）。
"""

from __future__ import annotations

import argparse
import json
import logging
import queue
import threading
import time
import tkinter as tk
import uuid
from pathlib import Path
from tkinter import ttk

from protocol import messages

from .net_client import NetClient
from .pending import PendingStore, flush_decision, flush_delay
from .sim_worker import atomic_write_json, read_json

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = PROJECT_ROOT / "config.json"
STUDENT_DATA_DIR = PROJECT_ROOT / "data" / "student"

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
FONT_TITLE = ("Microsoft YaHei UI", 19, "bold")
FONT_BIG = ("Consolas", 30, "bold")
FONT_OPT = ("Microsoft YaHei UI", 13)

# 批量题「一并提交」后等待 ACK/DUP 的上限；超时提示可重试（服务端按 qid 去重）
BATCH_ACK_TIMEOUT_MS = 8000
# 单题提交确认超时：超时后放开「提交中…」按钮，避免确认丢失后只能重开客户端
SUBMIT_ACK_TIMEOUT_MS = 8000

# 面向学生的错误文案：不在界面上暴露「字段 xxx 必须是…」这类内部措辞（M2）
FRIENDLY_ERROR = {
    1001: "课堂不存在或已被删除，请在课堂列表里换一间",
    1002: "身份校验未通过，请点「重新加入」",
    1003: "课堂当前不能加入（可能正在收卷），请稍后再试",
    1004: "本题已结束，本次提交未计入",
    1005: "已过截止时间，本次提交未计入",
    1006: "题号不存在，请联系老师",
    1007: "答案不合法",
    1008: "消息过大，请缩短答案后重试",
    1009: "提交内容格式有误，请检查后重试",
    1010: "当前身份不能执行该操作",
    1011: "服务端保存失败，已保留本地答案，请稍后重试",
    1012: "操作太频繁，请等 1~2 秒后重试",
    1013: "课堂人数已满，请在课堂列表里换一间",
    1014: "当前不能发言：老师已禁言或答题进行中",
    1015: "对方已离线，消息未送达",
}

log = logging.getLogger("classlive.student")


def load_config(path: str | Path) -> dict:
    with open(path, encoding="utf-8") as fp:
        return json.load(fp)


# 学号既进协议又参与 `data/student/<学号>/` 路径拼接：禁止路径分隔符、控制字符、
# 首尾点号与空白，长度 ≤32，避免 `../..` 把 token 写到数据目录之外。
_STUDENT_ID_BAD = set('\\/:*?"<>|')


def normalize_student_id(value: str) -> str | None:
    """校验并返回可安全使用的学号；不合法返回 None。"""
    text = str(value or "").strip()
    if not 1 <= len(text) <= 32:
        return None
    if text in (".", "..") or text.startswith(".") or text.endswith("."):
        return None
    if any(char in _STUDENT_ID_BAD or ord(char) < 32 for char in text):
        return None
    return text


def load_or_create_token(student_id: str) -> str:
    """`data/student/<sid>/token.json`：同一学号复用同一 token，重启后凭它认领旧会话（避免 1002）。"""
    safe_id = normalize_student_id(student_id)
    if safe_id is None:
        raise ValueError(f"学号不合法：{student_id!r}")
    student_id = safe_id
    path = STUDENT_DATA_DIR / student_id / "token.json"
    data = read_json(path)
    if data and data.get("student_id") == student_id and data.get("token"):
        return str(data["token"])
    token = uuid.uuid4().hex
    atomic_write_json(
        path, {"student_id": student_id, "token": token, "created_ts": messages.now_ts()}
    )
    return token


class StudentApp:
    def __init__(self, root: tk.Tk, config: dict, room_id: str | None = None):
        self.root = root
        self.config = config
        server_cfg = config["server"]
        room_cfg = config["room"]
        self.host = server_cfg.get("host", "127.0.0.1")
        self.port = int(server_cfg.get("port", 9000))
        self.room_id = str(room_id or room_cfg["room_id"])
        # v1.24：可选课堂口令（服务端配置 student.code 时才校验）
        self.class_code = str((config.get("student") or {}).get("code") or "").strip()

        self.events: queue.Queue = queue.Queue()
        self.heartbeat_s = int(config.get("timing", {}).get("heartbeat_interval_s", 10))
        self.client = self._make_client()
        self.token = ""
        self.pending: PendingStore | None = None
        self.resubmitting = False
        self._next_room = ""       # 老师新建课堂后告知的新房间号（点了按钮才切过去）
        # v1.19：本房间是否有老师在线的（WELCOME.teacher_online / 学生版 STATS 推送）
        self.teacher_online = True
        self._presence_notice_shown = False
        self.lobby_rooms: list[dict] = []   # 大厅：服务端推送的全部房间
        self._lobby_rows: list[dict] = []   # 当前筛选后展示的行（与列表索引对齐）
        self.joined = False
        self._ever_joined = False
        self._join_sid = ""
        self._joined_sid = ""
        self.current_qid = ""
        self.question_closed = True
        self.remaining_ms = 0
        self.countdown_anchor = 0.0
        self.option_rows: dict[str, tuple[tk.Frame, tk.Label, tk.Label, tk.Label]] = {}
        self.selected = ""
        self.selected_keys: set[str] = set()
        self.qtype = messages.Q_SINGLE
        self.fill_var = tk.StringVar()
        self._confirm_armed = False
        self.submitted = False
        self.submit_pending = False
        self.current_options: list[str] = []
        self.correct_answer = ""
        self._deadline_notified = False
        self._deadline_passed = False
        # 批量发题：本地按顺序展示，共用服务端的一个总截止时间
        self.batch_questions: list[dict] = []
        self.batch_index = -1
        self.batch_deadline_ts = 0
        # 批量题的「服务端当前时间」锚点：接收时刻的 server_ts + 本地单调时钟增量
        self.batch_server_ts = 0
        self.batch_received_mono = 0.0
        # 批量题新流程：逐题作答并本地保存草稿，全部答完后一并提交；可前后翻题
        self.batch_answers: dict[str, dict] = {}
        self.batch_submitted: set[str] = set()
        self.batch_closed: dict[str, str] = {}
        self._batch_submitting = False
        self._batch_confirm_submit = False
        self._batch_pending_qids: set[str] = set()
        self._batch_timer = None
        self._submit_timer = None
        # v1.23 聊天：服务端权威的禁言/答题锁定只用来渲染，客户端判断不作为放行依据
        self.chat_open = False
        self.chat_enabled = True
        self.chat_can_broadcast = True
        self.chat_room_locked = False
        self.chat_muted = False
        self.chat_mute_all = False
        self.chat_max_chars = messages.CHAT_MAX_CHARS
        self.chat_msgs: list[dict] = []
        self.chat_pending: dict[str, dict] = {}
        self.chat_send_refs: dict[str, str] = {}
        self.chat_unread = 0

        self._build_ui()
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self.root.after(100, self._poll_events)
        # 启动即拉一次课堂列表（未加入时也能看到大厅）；失败只提示，不影响后续加入
        self.root.after(300, self._refresh_lobby)

    # ------------------------------------------------------------------ UI
    def _build_ui(self) -> None:
        self.root.title("ClassLive Student · 学生端")
        self.root.configure(bg=BG)
        # 按屏幕可用尺寸自适应，避免低分辨率/高 DPI 下底部按钮被裁切
        screen_w = self.root.winfo_screenwidth()
        screen_h = self.root.winfo_screenheight()
        width = min(860, screen_w - 80)
        height = min(720, screen_h - 80)
        self.root.geometry(f"{width}x{height}")
        self.root.minsize(min(760, width), min(640, height))

        header = tk.Frame(self.root, bg=BG)
        header.pack(fill="x", padx=24, pady=(20, 10))
        tk.Label(header, text="ClassLive 学生端", bg=BG, fg=FG, font=FONT_TITLE).pack(side="left")
        self.status = tk.Label(
            header, text="未加入", bg=CARD_ALT, fg=MUTED, font=FONT_UI, padx=14, pady=7
        )
        self.status.pack(side="right")
        # v1.23：聊天入口常驻，未读数直接显示在按钮上；正文放在底部抽屉，避免挤压答题区
        self.chat_button = tk.Button(
            header,
            text="消息",
            command=self._toggle_chat,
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

        # 课堂内提醒条：老师新建课堂时提示「老师已在新房间」，不打断当前作答
        self.notice = tk.Frame(
            self.root, bg="#3a2f07", highlightbackground="#6b5a12", highlightthickness=1
        )
        self.notice_label = tk.Label(
            self.notice,
            text="",
            bg="#3a2f07",
            fg=YELLOW,
            font=FONT_UI,
            anchor="w",
            justify="left",
            wraplength=max(240, width - 240),
        )
        self.notice_label.pack(side="left", fill="x", expand=True, padx=14, pady=8)
        # 先 pack 的按钮贴着右边界：视觉顺序「退出并加入新房间」「知道了」
        self.notice_dismiss = tk.Button(
            self.notice,
            text="知道了",
            command=self._hide_notice,
            bg=CARD_ALT,
            fg=FG,
            activebackground=BORDER,
            activeforeground=FG,
            relief="flat",
            font=FONT_UI,
            padx=12,
            pady=4,
            cursor="hand2",
        )
        self.notice_dismiss.pack(side="right", padx=12, pady=8)
        self.notice_go = tk.Button(
            self.notice,
            text="退出并加入新房间",
            command=self._join_new_room,
            bg=ACCENT,
            fg=ACCENT_DARK,
            activebackground="#7adcf7",
            activeforeground=ACCENT_DARK,
            relief="flat",
            font=FONT_UI,
            padx=12,
            pady=4,
            cursor="hand2",
        )

        join_card = tk.Frame(self.root, bg=CARD, highlightbackground=BORDER, highlightthickness=1)
        join_card.pack(fill="x", padx=24, pady=(0, 12))
        self.join_card = join_card
        tk.Label(join_card, text="加入课堂", bg=CARD, fg=FG, font=FONT_LABEL).grid(
            row=0, column=0, columnspan=4, sticky="w", padx=18, pady=(14, 8)
        )

        tk.Label(join_card, text="学号", bg=CARD, fg=MUTED, font=FONT_UI).grid(
            row=1, column=0, padx=(18, 6), pady=(0, 16), sticky="w"
        )
        self.student_id_entry = tk.Entry(
            join_card,
            bg=CARD_ALT,
            fg=FG,
            insertbackground=FG,
            relief="flat",
            font=FONT_UI,
            width=14,
        )
        self.student_id_entry.insert(0, "S01")
        self.student_id_entry.grid(row=1, column=1, sticky="w", pady=(0, 16), ipady=6)

        tk.Label(join_card, text="昵称", bg=CARD, fg=MUTED, font=FONT_UI).grid(
            row=1, column=2, padx=(18, 6), pady=(0, 16), sticky="w"
        )
        self.nickname_entry = tk.Entry(
            join_card,
            bg=CARD_ALT,
            fg=FG,
            insertbackground=FG,
            relief="flat",
            font=FONT_UI,
            width=18,
        )
        self.nickname_entry.insert(0, "学生01")
        self.nickname_entry.grid(row=1, column=3, sticky="w", pady=(0, 16), ipady=6)

        self.join_button = tk.Button(
            join_card,
            text="加入课堂",
            command=self._join_async,
            bg=ACCENT,
            fg=ACCENT_DARK,
            activebackground="#7adcf7",
            activeforeground=ACCENT_DARK,
            relief="flat",
            font=FONT_LABEL,
            padx=20,
            pady=6,
            cursor="hand2",
        )
        self.join_button.grid(row=1, column=4, padx=(20, 18), pady=(0, 16))

        # 大厅：未加入课堂时展示所有仍存在的课堂，可按老师筛选后选择加入
        lobby = tk.Frame(join_card, bg=CARD)
        lobby.grid(row=2, column=0, columnspan=5, sticky="we", padx=18, pady=(0, 14))
        self.lobby = lobby
        bar = tk.Frame(lobby, bg=CARD)
        bar.pack(fill="x")
        tk.Label(bar, text="课堂列表", bg=CARD, fg=MUTED, font=FONT_UI).pack(side="left")
        self.teacher_filter = ttk.Combobox(bar, state="readonly", width=16, values=["全部老师"])
        self.teacher_filter.current(0)
        self.teacher_filter.pack(side="left", padx=(10, 8))
        self.teacher_filter.bind("<<ComboboxSelected>>", lambda _event: self._render_lobby())
        self.room_search = tk.Entry(
            bar, bg=CARD_ALT, fg=FG, insertbackground=FG, relief="flat", font=FONT_UI, width=16
        )
        self.room_search.pack(side="left", padx=(0, 8), ipady=3)
        self.room_search.bind("<KeyRelease>", lambda _event: self._render_lobby())
        tk.Button(
            bar,
            text="刷新",
            command=self._refresh_lobby,
            bg=CARD_ALT,
            fg=FG,
            activebackground=BORDER,
            activeforeground=FG,
            relief="flat",
            font=FONT_UI,
            padx=10,
            pady=2,
            cursor="hand2",
        ).pack(side="left")
        self.lobby_count = tk.Label(bar, text="— 个课堂", bg=CARD, fg=MUTED, font=FONT_UI)
        self.lobby_count.pack(side="right")

        self.room_list = tk.Listbox(
            lobby,
            height=5,
            bg=CARD_ALT,
            fg=FG,
            selectbackground=ACCENT_DARK,
            selectforeground=FG,
            relief="flat",
            font=FONT_UI,
            highlightthickness=0,
            activestyle="none",
            exportselection=False,
        )
        self.room_list.pack(fill="x", pady=(8, 0))
        self.room_list.bind("<<ListboxSelect>>", self._on_room_pick)
        self.lobby_hint = tk.Label(
            lobby,
            text="未加入课堂时可在这里选择老师创建的课堂（双击条目直接加入）",
            bg=CARD,
            fg=MUTED,
            font=FONT_UI,
            anchor="w",
        )
        self.lobby_hint.pack(fill="x", pady=(6, 0))
        self.room_list.bind("<Double-Button-1>", lambda _event: self._join_async())

        self.question_card = tk.Frame(
            self.root, bg=CARD, highlightbackground=BORDER, highlightthickness=1
        )
        question_card = self.question_card
        question_card.pack(fill="both", expand=True, padx=24, pady=(0, 12))
        top = tk.Frame(question_card, bg=CARD)
        top.pack(fill="x", padx=18, pady=(14, 6))
        tk.Label(top, text="当前题目", bg=CARD, fg=MUTED, font=FONT_UI).pack(side="left")
        self.qid_badge = tk.Label(
            top, text="等待发题", bg=CARD_ALT, fg=ACCENT, font=("Consolas", 12, "bold"), padx=10, pady=3
        )
        self.qid_badge.pack(side="left", padx=(10, 0))
        self.countdown_label = tk.Label(top, text="--:--", bg=CARD, fg=YELLOW, font=FONT_BIG)
        self.countdown_label.pack(side="right")

        # 批量题翻题条：仅批量发题时显示（答完一并提交，提交前后都可翻题）
        self.batch_nav = tk.Frame(question_card, bg=CARD)
        self.prev_button = tk.Button(
            self.batch_nav,
            text="← 上一题",
            command=self._prev_question,
            bg=CARD_ALT,
            fg=FG,
            activebackground=BORDER,
            activeforeground=FG,
            relief="flat",
            font=FONT_UI,
            padx=12,
            pady=4,
            cursor="hand2",
            disabledforeground="#5b718f",
        )
        self.prev_button.pack(side="left")
        self.batch_pos_label = tk.Label(
            self.batch_nav, text="", bg=CARD, fg=MUTED, font=("Microsoft YaHei UI", 11)
        )
        self.batch_pos_label.pack(side="left", expand=True)
        self.next_button = tk.Button(
            self.batch_nav,
            text="下一题 →",
            command=self._next_question,
            bg=CARD_ALT,
            fg=FG,
            activebackground=BORDER,
            activeforeground=FG,
            relief="flat",
            font=FONT_UI,
            padx=12,
            pady=4,
            cursor="hand2",
            disabledforeground="#5b718f",
        )
        self.next_button.pack(side="right")

        self.stem_label = tk.Label(
            question_card,
            text="加入课堂后，老师发题会实时出现在这里。",
            bg=CARD,
            fg=FG,
            font=FONT_LABEL,
            justify="left",
            anchor="w",
            wraplength=770,
        )
        self.stem_label.pack(fill="x", padx=18, pady=(6, 10))

        options = tk.Frame(question_card, bg=CARD)
        options.pack(fill="x", padx=18, pady=(0, 10))
        self.options_frame = options
        for idx, letter in enumerate(("A", "B", "C", "D")):
            row = tk.Frame(options, bg=CARD_ALT, highlightthickness=1, highlightbackground=CARD_ALT)
            row.pack(fill="x", pady=3)
            letter_label = tk.Label(
                row, text=letter, bg=CARD_ALT, fg=ACCENT, font=("Consolas", 15, "bold"), width=3
            )
            letter_label.pack(side="left", padx=(8, 0), pady=8)
            text_label = tk.Label(row, text="—", bg=CARD_ALT, fg=MUTED, font=FONT_OPT, anchor="w")
            text_label.pack(side="left", fill="x", expand=True, padx=(4, 10), pady=8)
            mark_label = tk.Label(
                row, text="", bg=CARD_ALT, fg=ACCENT, font=("Microsoft YaHei UI", 11, "bold"), width=6
            )
            mark_label.pack(side="right", padx=(0, 10), pady=8)
            self.option_rows[letter] = (row, letter_label, text_label, mark_label)
            for widget in (row, letter_label, text_label, mark_label):
                widget.bind("<Button-1>", lambda _event, key=letter: self._toggle_option(key))
            for widget in (row, letter_label, text_label, mark_label):
                widget.configure(cursor="hand2")

        self.fill_frame = tk.Frame(question_card, bg=CARD)
        self.fill_entry = tk.Entry(
            self.fill_frame,
            textvariable=self.fill_var,
            bg=CARD_ALT,
            fg=FG,
            insertbackground=FG,
            relief="flat",
            font=FONT_LABEL,
            width=48,
        )
        self.fill_entry.pack(side="left", ipady=8)
        self.fill_entry.bind("<Return>", lambda _event: self._on_fill_enter())
        self.fill_count = tk.Label(self.fill_frame, text="0/40", bg=CARD, fg=MUTED, font=("Consolas", 11))
        self.fill_count.pack(side="left", padx=(10, 0))
        self.fill_var.trace_add("write", self._on_fill_changed)

        self.submit_state = tk.Label(
            question_card,
            text="请选择一个答案后提交",
            bg=CARD,
            fg=MUTED,
            font=("Microsoft YaHei UI", 12, "bold"),
            anchor="w",
        )
        self.submit_state.pack(fill="x", padx=18, pady=(0, 6))

        actions = tk.Frame(question_card, bg=CARD)
        actions.pack(fill="x", padx=18, pady=(0, 6))
        self.submit_button = tk.Button(
            actions,
            text="提交答案",
            command=self._send_submit,
            bg=BG,
            fg=MUTED,
            activebackground=ACCENT,
            activeforeground=ACCENT_DARK,
            relief="flat",
            font=FONT_LABEL,
            padx=26,
            pady=8,
            state="disabled",
            disabledforeground="#5b718f",
            cursor="hand2",
        )
        self.submit_button.pack(side="left")
        self.selected_label = tk.Label(actions, text="未选择", bg=CARD, fg=MUTED, font=FONT_UI)
        self.selected_label.pack(side="left", padx=(14, 0))

        self.hint = tk.Label(
            question_card,
            text="加入课堂后，老师发题即可作答；提交结果会显示在上方状态行。",
            bg=CARD,
            fg=MUTED,
            font=("Microsoft YaHei UI", 11),
            anchor="w",
        )
        self.hint.pack(fill="x", padx=18, pady=(0, 14))
        # 抽屉挂在窗口根节点上（而不是题目卡片里）：卡片内容一多，卡片会把最后 pack 的
        # 子控件压成 0 高，聊天输入行就整行消失了。挂到根节点并用 before= 抢在题目卡片
        # 之前占位，窗口再矮也先保证「输入框 + 私聊老师」可见。
        self._build_chat_drawer(self.root)

    # ------------------------------------------------------------------ 聊天（v1.23）
    def _build_chat_drawer(self, parent: tk.Widget) -> None:
        """底部聊天抽屉：默认收起，点「消息」展开，避免遮挡答题区。"""
        self.chat_drawer = tk.Frame(parent, bg=CARD_ALT, highlightbackground=BORDER, highlightthickness=1)
        head = tk.Frame(self.chat_drawer, bg=CARD_ALT)
        head.pack(fill="x", padx=10, pady=(6, 2))
        tk.Label(head, text="课堂频道", bg=CARD_ALT, fg=ACCENT, font=FONT_UI).pack(side="left")
        self.chat_status = tk.Label(
            head,
            text="加入课堂后可在这里发言或私聊老师",
            bg=CARD_ALT,
            fg=MUTED,
            font=("Microsoft YaHei UI", 10),
            anchor="w",
        )
        self.chat_status.pack(side="left", padx=(10, 0), fill="x", expand=True)
        tk.Button(
            head,
            text="收起",
            command=self._toggle_chat,
            bg=CARD_ALT,
            fg=MUTED,
            activebackground=BORDER,
            activeforeground=FG,
            relief="flat",
            font=("Microsoft YaHei UI", 10),
            padx=8,
            cursor="hand2",
        ).pack(side="right")

        # 输入行必须比消息区先占位（side="bottom"）：消息区是 expand=True 的，窗口一矮，
        # Tk 会把「最后 pack 的子控件」挤出可视区——旧版被挤掉的正是输入框和「私聊老师」，
        # 学生就完全找不到发消息的入口（v1.26 修复）。
        row = tk.Frame(self.chat_drawer, bg=CARD_ALT)
        row.pack(side="bottom", fill="x", padx=10, pady=(6, 8))
        self.chat_entry = tk.Entry(
            row,
            bg=CARD,
            fg=FG,
            insertbackground=FG,
            relief="flat",
            font=("Microsoft YaHei UI", 11),
        )
        self.chat_entry.bind("<Return>", lambda _event: self._send_chat())
        self.chat_send_button = tk.Button(
            row,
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
        )
        # N1：私聊不受禁言/答题锁定影响，单独一个按钮，避免和频道发送共用一个禁用状态
        self.chat_dm_button = tk.Button(
            row,
            text="私聊老师",
            command=lambda: self._send_chat(private=True),
            bg=CARD,
            fg=YELLOW,
            activebackground=BORDER,
            activeforeground=YELLOW,
            relief="flat",
            font=FONT_UI,
            padx=10,
            cursor="hand2",
        )
        # 按钮从右往左先占位：宽度不够时收缩的是输入框，而不是把「私聊老师」裁到窗外
        self.chat_dm_button.pack(side="right", padx=(8, 0))
        self.chat_send_button.pack(side="right", padx=(8, 0))
        self.chat_entry.pack(side="left", fill="x", expand=True, ipady=5)

        body = tk.Frame(self.chat_drawer, bg=CARD_ALT)
        body.pack(fill="both", expand=True, padx=10, pady=(0, 4))
        scrollbar = tk.Scrollbar(body, orient="vertical", width=10, relief="flat")
        scrollbar.pack(side="right", fill="y")
        self.chat_text = tk.Text(
            body,
            height=3,
            wrap="word",
            bg=CARD_ALT,
            fg=FG,
            relief="flat",
            font=("Microsoft YaHei UI", 11),
            padx=6,
            pady=4,
            yscrollcommand=scrollbar.set,
            state="disabled",
        )
        self.chat_text.pack(side="left", fill="both", expand=True)
        scrollbar.configure(command=self.chat_text.yview)
        self.chat_text.tag_configure("mine", foreground=ACCENT)
        self.chat_text.tag_configure("private", foreground=YELLOW)
        self.chat_text.tag_configure("teacher", foreground=GREEN)
        self.chat_text.tag_configure("system", foreground=MUTED)

    def _fit_chat_lines(self) -> None:
        """按当前窗口高度决定消息区行数。

        抽屉是「底部附加面板」，窗口矮的时候它只能拿到很窄的一条空间；固定 6 行会让
        布局把输入行整行挤出窗口。矮窗口少显示几行、靠滚动条翻历史，换输入行永远可见。
        """
        try:
            height = int(self.root.winfo_height())
        except tk.TclError:
            return
        lines = 8 if height >= 900 else 5 if height >= 760 else 3
        if int(self.chat_text.cget("height")) != lines:
            self.chat_text.configure(height=lines)

    def _toggle_chat(self) -> None:
        self.chat_open = not self.chat_open
        if self.chat_open:
            # 窗口矮的时候这点高度就是「能不能看见私聊按钮」的关键：抽屉展开时先把
            # 底部那行通用提示收起来，关掉抽屉再放回去。
            self.hint.pack_forget()
            self._fit_chat_lines()
            self.chat_drawer.pack(
                side="bottom", fill="x", padx=24, pady=(0, 12), before=self.question_card
            )
            self.chat_unread = 0
            self._refresh_chat_button()
            self._render_chat()
            self.chat_entry.focus_set()
        else:
            self.chat_drawer.pack_forget()
            self.hint.pack(fill="x", padx=18, pady=(0, 14))
        self._refresh_chat_button()

    def _refresh_chat_button(self) -> None:
        if not hasattr(self, "chat_button"):
            return
        suffix = f" ({self.chat_unread})" if self.chat_unread else ""
        self.chat_button.configure(text=f"消息{suffix}")

    def _apply_chat_welcome(self, msg: dict) -> None:
        self.chat_enabled = bool(msg.get("chat_enabled", True))
        self.chat_max_chars = int(msg.get("chat_max_chars") or messages.CHAT_MAX_CHARS)
        self.chat_can_broadcast = bool(msg.get("chat_can_broadcast", True))
        self.chat_mute_all = bool(msg.get("chat_mute_all"))
        self.chat_muted = bool(msg.get("chat_muted"))
        self._refresh_chat_input()
        if self.chat_enabled and self.joined:
            self.client.send(
                messages.make(
                    messages.CHAT_HISTORY, self.room_id, scope="room", peer_id="", limit=50
                )
            )

    def _apply_chat_state(self, msg: dict) -> None:
        self.chat_mute_all = bool(msg.get("mute_all"))
        if msg.get("locked") is not None:
            self.chat_room_locked = bool(msg.get("locked"))
        if msg.get("can_broadcast") is not None:
            self.chat_can_broadcast = bool(msg.get("can_broadcast"))
        if msg.get("max_chars") is not None:
            self.chat_max_chars = int(msg.get("max_chars") or messages.CHAT_MAX_CHARS)
        if msg.get("muted") is not None:
            self.chat_muted = bool(msg.get("muted"))
        self._refresh_chat_input()

    def _chat_availability_reason(self) -> str:
        """聊天是否可用：只受「未开启 / 未加入」影响，私聊也受这两条约束。"""
        if not self.chat_enabled:
            return "本课堂未开启聊天"
        if not self.joined:
            return "加入课堂后可发言"
        return ""

    def _channel_lock_reason(self) -> str:
        """频道专属限制：禁言 / 答题中 / 学生只读。**不影响私聊**。"""
        base = self._chat_availability_reason()
        if base:
            return base
        if self.chat_mute_all:
            return "老师已开启全员禁言（仍可私聊老师）"
        if self.chat_muted:
            return "你已被老师禁言（仍可私聊老师）"
        if self.chat_room_locked:
            return "答题进行中，频道暂时只读（可私聊老师）"
        if not self.chat_can_broadcast:
            return "本课堂仅老师可在频道发言（可私聊老师）"
        return ""

    def _refresh_chat_input(self) -> None:
        if not hasattr(self, "chat_entry"):
            return
        unavailable = self._chat_availability_reason()
        channel_reason = self._channel_lock_reason()
        # 输入框与私聊按钮只看「聊天是否可用」；频道发送额外受禁言/答题锁定影响，
        # 否则学生被禁言或在答题中时连求助都发不出去。
        self.chat_entry.configure(state="normal" if not unavailable else "disabled")
        self.chat_send_button.configure(state="normal" if not channel_reason else "disabled")
        self.chat_dm_button.configure(state="normal" if not unavailable else "disabled")
        hint = channel_reason or f"Enter 发送 · 最多 {self.chat_max_chars} 字"
        self.chat_status.configure(text=hint, fg=YELLOW if channel_reason else MUTED)

    def _render_chat(self) -> None:
        if not hasattr(self, "chat_text"):
            return
        self.chat_text.configure(state="normal")
        self.chat_text.delete("1.0", "end")
        for item in self.chat_msgs[-200:]:
            self._insert_chat_line(item)
        for item in self.chat_pending.values():
            self._insert_chat_line(item)
        self.chat_text.configure(state="disabled")
        self.chat_text.see("end")

    def _insert_chat_line(self, item: dict) -> None:
        ts = time.strftime("%H:%M", time.localtime(int(item.get("ts") or 0) / 1000))
        mine = item.get("sender_id") == self._joined_sid
        who = "我" if mine else (item.get("sender_name") or item.get("sender_id") or "同学")
        prefix = "私聊 · " if item.get("scope") == messages.CHAT_SCOPE_PRIVATE else ""
        suffix = "（发送中…）" if item.get("pending") else ""
        tag = "mine" if mine else (
            "teacher" if item.get("sender_role") == messages.ROLE_TEACHER
            else ("private" if item.get("scope") == messages.CHAT_SCOPE_PRIVATE else "")
        )
        self.chat_text.insert(
            "end", f"[{ts}] {prefix}{who}：{item.get('text', '')}{suffix}\n", tag
        )

    def _send_chat(self, private: bool = False) -> None:
        unavailable = self._chat_availability_reason()
        if unavailable:
            self.chat_status.configure(text=unavailable, fg=YELLOW)
            return
        if not private and self._channel_lock_reason():
            # 频道被锁时不要静默失败，明确告诉学生「还可以私聊老师」
            self.chat_status.configure(text=self._channel_lock_reason(), fg=YELLOW)
            return
        text = self.chat_entry.get().strip()
        if not text:
            return
        if len(text) > self.chat_max_chars:
            self.chat_status.configure(
                text=f"消息太长：最多 {self.chat_max_chars} 字", fg=RED
            )
            return
        scope = messages.CHAT_SCOPE_PRIVATE if private else messages.CHAT_SCOPE_ROOM
        client_msg_id = uuid.uuid4().hex
        self.chat_pending[client_msg_id] = {
            "scope": scope,
            "sender_id": self._joined_sid,
            "sender_name": self._joined_sid,
            "sender_role": messages.ROLE_STUDENT,
            "to": "",
            "text": text,
            "mentions": [],
            "anonymous": False,
            "ts": messages.now_ts(),
            "pending": True,
        }
        frame = messages.make(
            messages.CHAT_SEND,
            self.room_id,
            scope=scope,
            to="",
            text=text,
            client_msg_id=client_msg_id,
            mentions=[],
        )
        self.chat_send_refs[frame["msg_id"]] = client_msg_id
        self.client.send(frame)
        self.chat_entry.delete(0, "end")
        self._render_chat()

    def _on_chat_message(self, msg: dict) -> None:
        if not self.chat_enabled:
            return
        client_msg_id = str(msg.get("client_msg_id") or "")
        if client_msg_id and client_msg_id in self.chat_pending:
            # 自己的回显：把「发送中」替换成服务端确认的版本。
            # 频道消息是广播回来的（可能已按 seq 入表），这里按 seq 覆盖而不是追加。
            self.chat_pending.pop(client_msg_id, None)
            seq = int(msg.get("seq") or 0)
            self.chat_msgs = [
                item
                for item in self.chat_msgs
                if not (
                    int(item.get("seq") or 0) == seq
                    and item.get("scope") == msg.get("scope")
                )
            ]
            self.chat_msgs.append(dict(msg))
        else:
            seq = int(msg.get("seq") or 0)
            scope = msg.get("scope")
            if any(
                int(item.get("seq") or 0) == seq and item.get("scope") == scope
                for item in self.chat_msgs
            ):
                return
            self.chat_msgs.append(dict(msg))
        self.chat_msgs.sort(key=lambda item: int(item.get("seq") or 0))
        mentions = msg.get("mentions") or []
        mentioned = bool(self._joined_sid and self._joined_sid in mentions) or (
            messages.CHAT_MENTION_ALL in mentions
        )
        if mentioned:
            self.chat_status.configure(text="有人 @ 了你", fg=YELLOW)
        if not self.chat_open:
            self.chat_unread += 1
            self._refresh_chat_button()
        self._render_chat()

    def _on_chat_history(self, msg: dict) -> None:
        items = [dict(item) for item in msg.get("messages") or [] if isinstance(item, dict)]
        if not items:
            return
        known = {
            (int(item.get("seq") or 0), item.get("scope")) for item in self.chat_msgs
        }
        for item in items:
            key = (int(item.get("seq") or 0), item.get("scope"))
            if key in known:
                continue
            self.chat_msgs.append(item)
        self.chat_msgs.sort(key=lambda item: int(item.get("seq") or 0))
        self._render_chat()

    def _reset_chat(self) -> None:
        self.chat_msgs.clear()
        self.chat_pending.clear()
        self.chat_send_refs.clear()
        self.chat_unread = 0
        self.chat_muted = False
        self.chat_mute_all = False
        self.chat_room_locked = False
        self._refresh_chat_button()
        self._render_chat()
        self._refresh_chat_input()

    # ------------------------------------------------------------------ 大厅（课堂列表）
    def _refresh_lobby(self) -> None:
        """拉一次最新课堂列表；连接动作放在后台线程，避免阻塞 UI。"""
        threading.Thread(target=self._do_refresh_lobby, name="student-lobby", daemon=True).start()

    def _do_refresh_lobby(self) -> None:
        if not self.client.is_connected and not self.client.connect():
            self.events.put(("state", ("lobby_failed", "连不上服务端，课堂列表暂不可用")))
            return
        self.client.start_heartbeat()
        self.client.send(messages.make(messages.ROOM_LIST, self.room_id))

    def _render_lobby(self, _event=None) -> None:
        rooms = list(self.lobby_rooms)
        owners: dict[str, str] = {}
        for room in rooms:
            key = str(room.get("owner_id") or "")
            owners.setdefault(key, str(room.get("owner_name") or "系统"))
        names = sorted(owners.values())
        values = ["全部老师"] + names
        self.teacher_filter.configure(values=values)
        if self.teacher_filter.get() not in values:
            self.teacher_filter.set("全部老师")
        wanted = self.teacher_filter.get()
        picked_owner = ""
        if wanted != "全部老师":
            picked_owner = next((key for key, name in owners.items() if name == wanted), "")
        keyword = self.room_search.get().strip().lower()

        rows: list[dict] = []
        for room in rooms:
            if picked_owner and str(room.get("owner_id") or "") != picked_owner:
                continue
            label = f"{room.get('room_id')} {room.get('title') or ''}".lower()
            if keyword and keyword not in label:
                continue
            rows.append(room)

        self._lobby_rows = rows
        self.room_list.delete(0, tk.END)
        for room in rows:
            self.room_list.insert(
                tk.END,
                f"{room.get('title') or room.get('room_id')}  [{room.get('room_id')}]"
                f"   老师 {room.get('owner_name') or '系统'}"
                f"   在线 {room.get('online') or 0}",
            )
        self.lobby_count.configure(text=f"{len(rows)} 个课堂")
        if not rows:
            self.lobby_hint.configure(
                text="没有匹配的课堂" if rooms else "暂时还没有老师创建课堂（可点「刷新」）"
            )
        else:
            self.lobby_hint.configure(
                text=f"当前将加入：房间 {self.room_id}（双击条目可直接加入）"
            )

    def _on_room_pick(self, _event=None) -> None:
        selection = self.room_list.curselection()
        if not selection:
            return
        index = int(selection[0])
        rows = getattr(self, "_lobby_rows", [])
        if index >= len(rows):
            return
        room = str(rows[index].get("room_id") or "")
        if not room:
            return
        self.room_id = room
        self.client.room_id = room
        self.root.title(f"ClassLive Student · 学生端 · 房间 {room}")
        self.lobby_hint.configure(text=f"已选择房间 {room}，点「加入课堂」进入")
        self._set_status(f"已选择课堂 {room}", YELLOW, "#3a2f07")

    def _on_room_closed(self, msg: dict) -> None:
        room = str(msg.get("room_id") or "")
        if room and room != self.room_id:
            self._refresh_lobby()   # 别的房间被删：刷新列表即可
            return
        self.joined = False
        self.client.auto_reconnect = False
        self._reset_batch_state()
        self._reset_join_ui()
        self._set_status(f"所在课堂 {room} 已被老师删除，已自动退出", YELLOW, "#3a2f07")
        self._show_notice(f"老师已删除课堂 {room}，你已被自动退出，可重新选择课堂加入。")
        self._refresh_lobby()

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

    def _join_new_room(self) -> None:
        """退出旧房间并切到老师的新房间。

        服务端按房间隔离会话，必须先断开旧连接（此时桥/服务端才会允许换房），
        再用新 room_id 重新 JOIN；旧房间里的其他人不受影响。
        """
        room = self._next_room
        if not room:
            return
        student_id = normalize_student_id(
            self.student_id_entry.get().strip() or self._join_sid
        )
        if student_id is None:
            self._set_status("学号不合法，请先修改学号再切换房间", RED, "#3d1220")
            return
        nickname = self.nickname_entry.get().strip() or student_id
        self._next_room = ""
        self._hide_notice()
        old = self.client
        old.auto_reconnect = False
        try:
            old.close()
        except Exception:  # noqa: BLE001 - 关闭旧连接失败不影响换房
            log.warning("关闭旧连接失败", exc_info=True)
        self.room_id = room
        self.client = self._make_client()
        self.root.title(f"ClassLive Student · 学生端 · 房间 {room}")
        self.joined = False
        self._reset_join_ui()
        self.join_button.configure(state="disabled", text="正在加入新房间…")
        self._set_status(f"正在加入新课堂（房间 {room}）…", YELLOW, "#3a2f07")
        self.hint.configure(text=f"已退出旧课堂，正在加入老师的新课堂 {room}…", fg=MUTED)
        threading.Thread(
            target=self._do_join,
            args=(student_id, nickname),
            name="student-join",
            daemon=True,
        ).start()

    def _join_async(self) -> None:
        if self.joined:
            return
        student_id = normalize_student_id(self.student_id_entry.get())
        if student_id is None:
            self._set_status("学号不合法：只能用 1~32 个字符，且不能包含 / \\ : * ? \" < > |", RED, "#3d1220")
            return
        nickname = self.nickname_entry.get().strip() or student_id
        self._set_status("正在连接…", YELLOW, "#3a2f07")
        self.join_button.configure(state="disabled")
        threading.Thread(
            target=self._do_join, args=(student_id, nickname), name="student-join", daemon=True
        ).start()

    def _do_join(self, student_id: str, nickname: str) -> None:
        self._join_sid = student_id
        self.token = load_or_create_token(student_id)
        self.pending = PendingStore(STUDENT_DATA_DIR, student_id)
        # 每次手动加入都恢复自动重连：之后的网络闪断仍可自愈
        self.client.auto_reconnect = True
        # 大厅里选中的课堂可能和客户端创建时的房间号不同：JOIN 用的是 client.room_id
        self.client.room_id = self.room_id
        if not self.client.connect():
            self.events.put(("join_failed", "无法连接服务端"))
            return
        if not self.client.join(
            student_id,
            nickname,
            messages.ROLE_STUDENT,
            token=self.token,
            code=self.class_code,
        ):
            self.events.put(("join_failed", "JOIN 发送失败"))
            return
        self.events.put(("join_sent", student_id))

    def _poll_events(self) -> None:
        while True:
            try:
                kind, payload = self.events.get_nowait()
            except queue.Empty:
                break
            if kind == "msg":
                self._handle_message(payload)
            elif kind == "state":
                self._handle_state(*payload)
            elif kind == "join_failed":
                self._set_status(payload, RED, "#3d1220")
                self.join_button.configure(state="normal")
            elif kind == "join_sent":
                self._set_status("已发送 JOIN，等待 WELCOME…", YELLOW, "#3a2f07")
            elif kind == "resubmit_done":
                self._on_resubmit_done(*payload)
        self._update_countdown()
        self.root.after(100, self._poll_events)

    def _show_notice(self, text: str, next_room: str = "") -> None:
        """顶部提醒条：只提示、不改变「已加入」状态（老师新建课堂时使用）。

        `next_room` 非空时额外显示「退出并加入 <新房间>」按钮——学生必须自己
        退出旧房间才允许换房，所以这里不能自动切。
        """
        # v1.23：不带新房间的提醒（如「当前老师不在线」）不能把「去新课堂」的入口清掉，
        # 否则老师新建课堂后再来一条提醒，学生就再也点不到新房间了。
        if next_room:
            self._next_room = str(next_room)
        self.notice_label.configure(text=text)
        if self._next_room:
            self.notice_go.configure(text=f"退出并加入 {self._next_room}")
            self.notice_go.pack(side="right", padx=(0, 8), pady=8)
            # 有明确去处时只留「退出并加入」，避免点「知道了」关掉提醒后找不到入口
            self.notice_dismiss.pack_forget()
        else:
            self.notice_go.pack_forget()
            if not self.notice_dismiss.winfo_manager():
                self.notice_dismiss.pack(side="right", padx=12, pady=8)
        if not self.notice.winfo_manager():
            self.notice.pack(fill="x", padx=24, pady=(0, 12), before=self.join_card)

    def _hide_notice(self) -> None:
        self.notice.pack_forget()

    def _reset_join_ui(self) -> None:
        """回到「可重新加入」状态：B5——TCP 建连失败也必须释放加入按钮，
        否则界面显示「已加入」但实际没有连接，用户无法手动重试。"""
        self.joined = False
        self.join_button.configure(state="normal", text="重新加入")
        self.student_id_entry.configure(state="normal")
        self.nickname_entry.configure(state="normal")
        self._reset_chat()
        self._refresh_submit_button()
        # 回到「未加入」：显示大厅（课堂列表）
        if not self.lobby.winfo_manager():
            self.lobby.grid()

    def _handle_state(self, event: str, detail: str) -> None:
        if event == "connect_failed":
            self._reset_join_ui()
            self._set_status("连接失败：请确认服务端已启动", RED, "#3d1220")
        elif event == "disconnected":
            self._set_status("连接断开，自动重连中…", YELLOW, "#3a2f07")
        elif event == "reconnected":
            self._set_status("重连成功，会话已认领", GREEN, ACCENT_DARK)
        elif event == "reconnect_failed":
            self._reset_join_ui()
            self._set_status("重连失败，请重新加入", RED, "#3d1220")
        elif event == "reconnecting":
            self._set_status(detail or "重连中…", YELLOW, "#3a2f07")
        elif event == "suspect":
            # v1.24：服务端 30s 判 SUSPECT，客户端提前提示，避免用户以为一切正常
            self._set_status(detail or "网络不稳定，请勿关闭页面", YELLOW, "#3a2f07")
        elif event == "suspect_cleared":
            if self.joined:
                self._set_status("网络已恢复", GREEN, ACCENT_DARK)
        elif event == "lobby_failed":
            self._set_status(detail or "课堂列表不可用", RED, "#3d1220")

    def _handle_message(self, msg: dict) -> None:
        msg_type = msg["type"]
        if msg_type == messages.WELCOME:
            self.joined = True
            self._ever_joined = True
            self._joined_sid = self._join_sid
            self._hide_notice()
            self.join_button.configure(state="disabled", text="已加入")
            self.student_id_entry.configure(state="disabled")
            self.nickname_entry.configure(state="disabled")
            self._set_status("已加入课堂", GREEN, ACCENT_DARK)
            self.hint.configure(text=f"session={msg['session_id'][:8]}… 等待老师发题", fg=MUTED)
            self._refresh_submit_button()
            if self.lobby.winfo_manager():
                self.lobby.grid_remove()   # 已加入：大厅收起
            self._apply_teacher_presence(msg.get("teacher_online"))
            self._apply_chat_welcome(msg)
            self._send_resync()
        elif msg_type == messages.STATS:
            # v1.19：服务端在老师上下线时推一条学生版 STATS（只带 online/teacher_online）
            self._apply_teacher_presence(msg.get("teacher_online"))
        elif msg_type == messages.Q_STARTED:
            self._reset_batch_state()
            self._on_q_started(msg)
        elif msg_type == messages.BATCH_STARTED:
            self._on_batch_started(msg)
        elif msg_type == messages.Q_CLOSED:
            self._on_q_closed(msg)
        elif msg_type == messages.SUBMIT_ACK:
            self._on_ack(msg)
        elif msg_type == messages.SUBMIT_DUP:
            self._on_dup(msg)
        elif msg_type == messages.ERROR:
            self._on_error(msg)
        elif msg_type == messages.RESYNC_STATE:
            self._on_resync_state(msg)
        elif msg_type == messages.ROOM_RESET:
            self._on_room_reset(msg)
        elif msg_type == messages.ROOM_LIST_RESULT:
            self.lobby_rooms = [
                item for item in msg.get("rooms") or [] if isinstance(item, dict)
            ]
            self._render_lobby()
        elif msg_type == messages.ROOM_CLOSED:
            self._on_room_closed(msg)
        elif msg_type == messages.Q_REMOVED:
            self._on_q_removed(msg)
        elif msg_type == messages.CHAT_MESSAGE:
            self._on_chat_message(msg)
        elif msg_type == messages.CHAT_STATE:
            self._apply_chat_state(msg)
        elif msg_type == messages.CHAT_HISTORY_RESULT:
            self._on_chat_history(msg)
        log.info("收到 %s", msg_type)

    def _apply_teacher_presence(self, teacher_online) -> None:
        """v1.19：房间里没有老师时提示「当前老师不在线」，老师回来自动收起。

        服务端每次老师上下线都会推一条学生版 STATS；WELCOME 里也带首屏状态，
        因此中途加入的学生不需要等下一次状态变化。
        """
        if teacher_online is None:
            return
        online = bool(teacher_online)
        if online == self.teacher_online:
            return
        self.teacher_online = online
        if not self.joined:
            return
        if online:
            if self._presence_notice_shown:
                self._presence_notice_shown = False
                self._hide_notice()
            self.hint.configure(text="老师已回到课堂，等待老师发题", fg=MUTED)
            self._set_status("老师已回到课堂", GREEN, ACCENT_DARK)
            return
        self._presence_notice_shown = True
        self._set_status("当前老师不在线", YELLOW, "#3a2f07")
        self.hint.configure(
            text="当前老师不在线：题目与提交记录都还在，等老师重新进入课堂即可继续",
            fg=YELLOW,
        )
        self._show_notice("当前老师不在线。老师重新进入课堂后，本提示会自动消失。")

    def _send_resync(self) -> None:
        """WELCOME 后主动查「这题我交过没有」；带本地 pending 的 qid，避免服务端兜底错题。"""
        pending = self.pending.load() if self.pending else None
        qid = str(pending.get("qid", "")) if pending else ""
        self.client.send(messages.make(messages.RESYNC, self.room_id, qid=qid))

    def _on_room_reset(self, msg: dict) -> None:
        """老师新建课堂：老师去了新房间，本端仍留在旧房间。

        只弹提醒，不动「已加入」状态、不清题面（旧房间的题与记录都还在）；
        想跟过去要点提醒条上的「退出并加入 <新房间>」，因为服务端按房间隔离，
        必须先退出旧房间才允许换房。
        """
        next_room = str(msg.get("next_room_id") or "")
        if not next_room:
            self._show_notice("老师已开启新一轮课堂，请按老师提示操作。")
            self._set_status("老师已开启新一轮课堂", YELLOW, "#3a2f07")
            return
        title = str(msg.get("next_room_title") or next_room)
        self._set_status(f"老师已在新课堂 {next_room}，你仍在旧课堂", YELLOW, "#3a2f07")
        self.hint.configure(
            text=f"想进入老师的新课堂：点顶部「退出并加入 {next_room}」（先退出当前房间再加入新房间）",
            fg=MUTED,
        )
        self._show_notice(
            f"老师已开启新课堂「{title}」（房间 {next_room}）。你仍留在当前课堂，"
            "进入新课堂需要先退出当前房间再重新加入。",
            next_room,
        )

    def _on_q_removed(self, msg: dict) -> None:
        """B8：老师删除题目 → 清本地缓存；若正是当前题/待补交题，明确提示并回到等待发题。"""
        qid = str(msg.get("qid") or "")
        if not qid:
            return
        pending = self.pending.load() if self.pending else None
        if pending is not None and str(pending.get("qid", "")) == qid and self.pending is not None:
            self.pending.clear("q_removed")
        if self.current_qid != qid:
            self.hint.configure(text=f"题目 {qid} 已被老师删除", fg=YELLOW)
            return

        self.current_qid = ""
        self.question_closed = True
        self.remaining_ms = 0
        self.submitted = False
        self.submit_pending = False
        self.resubmitting = False
        self.selected = ""
        self.selected_keys = set()
        self._confirm_armed = False
        self.correct_answer = ""
        self.current_options = []
        self.fill_var.set("")
        self.qid_badge.configure(text="本题已删除", fg=ACCENT)
        self.stem_label.configure(text="老师已删除本题，请等待下一题。", fg=MUTED)
        for letter in ("A", "B", "C", "D"):
            _row, _letter_label, text_label, _mark = self.option_rows[letter]
            text_label.configure(text="—")
            self._paint_option(letter, "idle")
        self._layout_for_qtype()
        self.selected_label.configure(text="未选择", fg=MUTED)
        self.countdown_label.configure(text="--:--", fg=MUTED)
        self._set_submit_state("请等待老师发下一题", MUTED)
        self._refresh_submit_button()
        self._set_status("老师已删除本题，请等待下一题", YELLOW, "#3a2f07")

    def _on_resync_state(self, msg: dict) -> None:
        """R9 三态：已计票 → 回填；可补交 → 抖动后重发；其余 → 保留缓存。"""
        batch_qid = str(msg.get("qid") or "")
        if self.batch_questions and self._is_batch_qid(batch_qid):
            # 批量题：服务端已有该题答案则记入本地；未计票也不自动重发，
            # 由学生在「提交全部」时主动重试（服务端按 qid 去重）。
            if msg.get("my_submission"):
                self.batch_submitted.add(batch_qid)
                if batch_qid == self.current_qid:
                    self.submitted = True
                    self.submit_pending = False
                    self._repaint_options()
                    self._refresh_submit_button()
            return
        pending = self.pending.load() if self.pending else None
        decision = flush_decision(pending, msg, auto_submit_draft=False)
        log.info("RESYNC_STATE decision=%s", decision)
        if decision == "wait":
            if self.current_qid and msg.get("qid") == self.current_qid:
                self.hint.configure(text=f"RESYNC：{self.current_qid}，无需补交", fg=MUTED)
            else:
                self.hint.configure(text="等待老师发题", fg=MUTED)
            return
        if decision == "landed":
            qid = str(msg.get("qid") or "")
            if self.pending is not None:
                self.pending.clear("resync_landed")
            if not qid or qid == self.current_qid:
                self.submitted = True
                self.submit_pending = False
                self.resubmitting = False
                self._set_submit_state("已计票（服务端已有本题答案）", GREEN)
                self._refresh_submit_button()
                self.hint.configure(text="服务端确认本题已计票，无需补交", fg=GREEN)
            else:
                # 旧题的确认：只记录，不改当前题状态
                self.hint.configure(text=f"{qid} 已计票，继续当前题", fg=MUTED)
            return
        if decision == "dead":
            # 本题已收卷/已截止：立即停止确认重试，明确告知「未计票」
            qid = str(msg.get("qid") or "")
            self.submit_pending = False
            self.resubmitting = False
            if self.pending is not None:
                self.pending.clear("resync_dead")
            if not self.current_qid or qid == self.current_qid:
                self._deadline_passed = True
                self._set_submit_state("本题已结束，本次未计票", RED)
                self._refresh_submit_button()
                self.hint.configure(text="本题已收卷或已截止，本次未计票；等待老师发下一题", fg=RED)
            return
        if decision == "give_up":
            # 终态：停止确认重试并解除按钮锁
            self.submit_pending = False
            self.resubmitting = False
            if self.pending is not None:
                self.pending.clear("give_up")
            self._set_submit_state("补交已达上限：本题未计票", RED)
            self._refresh_submit_button()
            self.hint.configure(text="本题补交尝试已达上限，不再重发", fg=RED)
            return

        # flush：抖动 0~300ms 后由后台线程重发（复用 nonce）；已在补交中则不重复发起
        if self.resubmitting:
            return
        self.resubmitting = True
        self.submit_pending = True
        self._set_submit_state("补交中：正在向服务端补交…", YELLOW)
        self._refresh_submit_button()
        self.hint.configure(text="连接已恢复，正在补交本题答案", fg=YELLOW)
        threading.Thread(
            target=self._flush_pending_async, name="student-resubmit", daemon=True
        ).start()

    def _flush_pending_async(self) -> None:
        time.sleep(flush_delay())
        current = self.pending.load() if self.pending else None
        if not current:
            self.events.put(("resubmit_done", ("skip", "")))
            return
        if self.pending is not None:
            try:
                self.pending.record_attempt()
            except OSError as exc:
                # B7：写盘失败不能带走补交线程（否则 resubmit_done 永不发出、按钮卡死）
                log.warning("补交次数落盘失败，已按内存态继续: %s", exc)
        qid = str(current.get("qid", ""))
        answer = current.get("answer")
        nonce = str(current.get("nonce", "")) or uuid.uuid4().hex
        sent = self.client.send(
            messages.make(
                messages.SUBMIT,
                self.room_id,
                qid=qid,
                answer=answer,
                nonce=nonce,
                local_ts=messages.now_ts(),
            )
        )
        self.events.put(("resubmit_done", ("sent" if sent else "failed", qid)))

    def _on_resubmit_done(self, result: str, qid: str) -> None:
        if result == "sent":
            self.hint.configure(text=f"已补交 {qid}，等待服务端确认…", fg=YELLOW)
            return
        if result == "skip":
            return
        self.submit_pending = False
        self.resubmitting = False
        self._set_submit_state("补交发送失败：连接已断开，下次重连再试", RED)
        self._refresh_submit_button()

    def _on_error(self, msg: dict) -> None:
        code = int(msg["code"])
        ref = str(msg.get("ref_msg_id") or "")
        if ref and ref in self.chat_send_refs:
            # 聊天发送失败：只影响这条消息，不能把答题提交状态一起改掉
            client_msg_id = self.chat_send_refs.pop(ref)
            self.chat_pending.pop(client_msg_id, None)
            self.chat_status.configure(
                text=FRIENDLY_ERROR.get(code, "消息发送失败，请重试"), fg=RED
            )
            self._render_chat()
            return
        # 任何错误都代表这次提交有了结果：先停掉确认超时，别再弹「等待确认超时」
        self._cancel_submit_timer()
        text = FRIENDLY_ERROR.get(code, "操作失败，请重试")
        if code == 1002 and self._ever_joined and self._join_sid == self._joined_sid:
            # G2：断网后旧会话仍处于 SUSPECT/DEAD 观察期时，新凭证重连会被拒；
            # 这不是身份错误，提示用户等待旧连接回收，而不是让他们反复点「重新加入」。
            text = "连接恢复中：旧连接尚未释放，请约 30–60 秒后点「重新加入」"
        if code in (1007, 1009) and msg.get("msg"):
            # 语义/格式错误的具体原因（如「选项 E 不在本题范围内」）对改答案有用，保留
            text = f"{text}：{msg['msg']}"
        self._set_status(text, RED, "#3d1220")
        # R9 矩阵：1004/1005/1007/1009 永久失败 → 清；1001/1002/1003 可重试 → 留
        if code in (1004, 1005, 1007, 1009) and self.pending is not None:
            self.pending.clear(f"error_{code}")
        elif self.pending is not None:
            self.pending.note_error(code)
        if code == 1001 and not self.joined:
            # 房间不存在（老师把课堂删了）：关掉自动重连，否则客户端会对着已删除的房间
            # 反复 JOIN/PING，界面一直显示「正在重连」，换房也点不动
            self.client.auto_reconnect = False
            self.joined = False
            self._reset_join_ui()
            self._refresh_lobby()
        if code in (1002, 1013):
            # 1002 未加入/凭证冲突、1013 房间满员：必须放开加入按钮，否则卡在「正在加入」
            self.joined = False
            self._reset_join_ui()
            if code == 1013:
                self._refresh_lobby()
        elif code == 1012:
            # 限流：不是失败，只提示退避；按钮状态保持不变
            self.submit_pending = False
            self.resubmitting = False
            if self.batch_questions:
                self._batch_submitting = False
                self._batch_pending_qids.clear()
                self._cancel_batch_submit_timer()
            self._set_submit_state("操作太频繁：请等 1~2 秒后重试", YELLOW)
            self._refresh_submit_button()
        elif code in (1004, 1005) and self.batch_questions:
            # 批量题截止/收卷：停止整批提交，未确认的题保留在本地，收卷后可继续翻阅
            self._batch_submitting = False
            self._batch_pending_qids.clear()
            self._cancel_batch_submit_timer()
            self._set_submit_state(
                "已收卷：本批提交已结束" if code == 1004 else "已截止：本批提交已结束", RED
            )
            self._refresh_submit_button()
        elif code in (1004, 1005):
            self.submit_pending = False
            self.resubmitting = False
            self._set_submit_state(
                "已收卷：本次提交未计入" if code == 1004 else "已截止：本次提交未计入", RED
            )
            self._refresh_submit_button()
        elif code in (1007, 1009):
            # 可重试的语义/格式错误（如题目被编辑后旧答案越界）：
            # 必须解除「提交中」锁定并恢复按钮，否则用户无法改答案重交。
            self.submit_pending = False
            self.resubmitting = False
            if self.batch_questions:
                self._batch_submitting = False
                self._batch_pending_qids.clear()
                self._cancel_batch_submit_timer()
            self._set_submit_state(
                "答案不合法：请修改后重新提交" if code == 1007 else "提交格式有误：请检查后重新提交",
                RED,
            )
            self._refresh_submit_button()

    def _on_batch_started(self, msg: dict) -> None:
        """批量发题：整批题面一次到达，学生逐题作答并本地保存，全部答完后一并提交。"""
        questions = [dict(item) for item in msg.get("questions") or []]
        if not questions:
            return
        qids = [str(item.get("qid")) for item in questions]
        same_batch = qids == [str(item.get("qid")) for item in self.batch_questions]
        if not same_batch:
            # 新的一批：清空上一批的本地草稿/提交/收卷状态
            self.batch_answers = {}
            self.batch_submitted = set()
            self.batch_closed = {}
            self._batch_submitting = False
            self._batch_confirm_submit = False
            self._batch_pending_qids = set()
            self._cancel_batch_submit_timer()
        self.batch_questions = questions
        # v1.23：同一批题重新到达（断网重连 / 进程重启）时把本地草稿填回来
        self._restore_batch(qids)
        self.batch_deadline_ts = int(msg.get("deadline_ts") or 0)
        # G-2：批量题必须用服务端的 server_ts 作为倒计时基准，避免学生机时钟偏移；
        # 同时记录本地单调时钟锚点，后续切到第 N 题时补偿已流逝时间。
        self.batch_server_ts = int(msg.get("server_ts") or messages.now_ts())
        self.batch_received_mono = time.monotonic()
        for item in msg.get("submitted_qids") or []:
            self.batch_submitted.add(str(item))
        if not (same_batch and 0 <= self.batch_index < len(questions)):
            remaining = [index for index, qid in enumerate(qids) if qid not in self.batch_submitted]
            self.batch_index = remaining[0] if remaining else len(questions) - 1
        self.question_closed = all(qid in self.batch_closed for qid in qids)
        self._show_batch_question()

    def _reset_batch_state(self) -> None:
        """退出批量上下文（单题发题 / 离开房间）：清空整批本地状态并隐藏翻题条。"""
        self.batch_questions = []
        self.batch_index = -1
        self.batch_answers = {}
        self.batch_submitted = set()
        self.batch_closed = {}
        self._batch_submitting = False
        self._batch_confirm_submit = False
        self._batch_pending_qids = set()
        self._cancel_batch_submit_timer()
        if hasattr(self, "batch_nav"):
            self.batch_nav.pack_forget()

    def _is_batch_qid(self, qid: str) -> bool:
        return any(str(item.get("qid")) == qid for item in self.batch_questions)

    def _batch_has_answer(self, qid: str) -> bool:
        draft = self.batch_answers.get(qid)
        if not draft:
            return False
        answer = draft.get("answer")
        if isinstance(answer, list):
            return 1 <= len(answer) <= 4
        return bool(str(answer or "").strip())

    def _remember_batch_answer(self) -> None:
        """把当前题的作答（含空答案）同步到本地草稿，供翻题时恢复。"""
        if not self.batch_questions or not self.current_qid:
            return
        self._batch_confirm_submit = False
        if self.current_qid in self.batch_submitted:
            return
        payload = self._answer_payload()
        has_answer = (
            1 <= len(payload) <= 4 if isinstance(payload, list) else bool(str(payload).strip())
        )
        if has_answer:
            self.batch_answers[self.current_qid] = {"qtype": self.qtype, "answer": payload}
        else:
            self.batch_answers.pop(self.current_qid, None)
        self._persist_batch()

    # ------------------------------------------------------------------ 批量草稿落盘
    def _batch_file(self) -> Path | None:
        """批量草稿文件：`data/student/<学号>/batch-<房间>.json`（v1.23）。"""
        sid = normalize_student_id(self._join_sid or self.student_id_entry.get())
        if sid is None or not self.room_id:
            return None
        return STUDENT_DATA_DIR / sid / f"batch-{self.room_id}.json"

    def _persist_batch(self) -> None:
        """把整批作答落盘：进程被杀/断网重开时，草稿不该只剩内存里。"""
        path = self._batch_file()
        if path is None or not self.batch_questions:
            return
        try:
            atomic_write_json(
                path,
                {
                    "room_id": self.room_id,
                    "qids": [str(item.get("qid")) for item in self.batch_questions],
                    "answers": self.batch_answers,
                    "submitted": sorted(self.batch_submitted),
                    "saved_ts": messages.now_ts(),
                },
            )
        except (OSError, ValueError) as exc:
            log.warning("批量草稿落盘失败，退化为内存态: %s", exc)

    def _restore_batch(self, qids: list[str]) -> None:
        """同一批题重新到达（重连/重启）时，把本地草稿填回去。"""
        path = self._batch_file()
        if path is None:
            return
        data = read_json(path)
        if not isinstance(data, dict) or list(data.get("qids") or []) != qids:
            return
        answers = data.get("answers")
        if isinstance(answers, dict):
            for qid, item in answers.items():
                if str(qid) in qids and isinstance(item, dict) and "answer" in item:
                    self.batch_answers[str(qid)] = item
        for qid in data.get("submitted") or []:
            if str(qid) in qids:
                self.batch_submitted.add(str(qid))
        log.info("批量草稿已恢复：%d 题", len(self.batch_answers))

    def _prev_question(self) -> None:
        if not self.batch_questions or self.batch_index <= 0:
            return
        self._remember_batch_answer()
        self.batch_index -= 1
        self._show_batch_question()

    def _next_question(self) -> None:
        if not self.batch_questions or self.batch_index + 1 >= len(self.batch_questions):
            return
        self._remember_batch_answer()
        self.batch_index += 1
        self._show_batch_question()

    def _show_batch_question(self) -> None:
        """渲染批量题中的某一题：恢复该题草稿，并沿用整批共用的截止时间。"""
        if not (0 <= self.batch_index < len(self.batch_questions)):
            return
        question = self.batch_questions[self.batch_index]
        qid = str(question.get("qid") or "")
        closed = self.question_closed or qid in self.batch_closed
        # 服务端当前时间 ≈ 接收 BATCH_STARTED 时的 server_ts + 本地单调时钟增量；
        # 不使用本地墙钟，保证与学生机时区/时钟偏移无关。
        server_now = self.batch_server_ts + int(
            (time.monotonic() - self.batch_received_mono) * 1000
        )
        self.current_qid = qid
        self.qtype = str(question.get("qtype") or messages.Q_SINGLE)
        self.question_closed = closed
        self.correct_answer = self.batch_closed.get(qid, "")
        self.submitted = qid in self.batch_submitted
        self.submit_pending = qid in self._batch_pending_qids
        self.resubmitting = False
        self._confirm_armed = False
        self.selected = ""
        self.selected_keys = set()
        self.fill_var.set("")
        # 已收卷或本题已计票后锁定输入，避免改了显示却没保存（批量题提交不可撤回）
        self.fill_entry.configure(state="disabled" if (closed or self.submitted) else "normal")
        draft = self.batch_answers.get(qid) or {}
        answer = draft.get("answer")
        if isinstance(answer, list):
            self.selected_keys = {str(item) for item in answer}
        elif self.qtype == messages.Q_FILL:
            self.fill_var.set(str(answer or "")[:40])
        elif answer:
            self.selected = str(answer)
            self.selected_keys = {self.selected}
        self.current_options = [str(item) for item in question.get("options") or []]
        self.remaining_ms = max(0, self.batch_deadline_ts - server_now)
        self.countdown_anchor = time.monotonic()
        self._deadline_notified = False
        self._deadline_passed = self.remaining_ms <= 0

        total = len(self.batch_questions)
        self.qid_badge.configure(
            text=f"{qid} · {self.batch_index + 1}/{total}", fg=MUTED if closed else ACCENT
        )
        self.stem_label.configure(text=str(question.get("stem") or ""), fg=FG)
        for idx, letter in enumerate(("A", "B", "C", "D")):
            _row, _letter_label, text_label, _mark = self.option_rows[letter]
            text_label.configure(
                text=self.current_options[idx] if idx < len(self.current_options) else "—"
            )
        self._layout_for_qtype()
        if self.selected_keys:
            self.selected_label.configure(text=f"已选 {self._answer_text()}", fg=ACCENT)
        elif self.qtype == messages.Q_FILL and self.fill_var.get():
            self.selected_label.configure(text="已填写", fg=ACCENT)
        else:
            self.selected_label.configure(text="未选择", fg=MUTED)
        if closed:
            self.countdown_label.configure(text="已收卷", fg=MUTED)
        self._repaint_options()
        self._refresh_batch_nav()
        self._refresh_submit_button()

        answered = sum(1 for item in self.batch_questions if self._batch_has_answer(str(item.get("qid"))))
        if closed:
            answer_text = ""
            if self.correct_answer:
                answer_text = (
                    f"标准答案「{self.correct_answer}」"
                    if self.qtype == messages.Q_FILL
                    else f"正确答案 {self.correct_answer}"
                )
            state = "已收卷 · 你的提交已计票" if self.submitted else "已收卷 · 本题未提交"
            self._set_submit_state(state + (f" · {answer_text}" if answer_text else ""), GREEN if self.submitted else RED)
            self.hint.configure(
                text=f"{answer_text or '本题已收卷'}；可用「上一题 / 下一题」查看本批各题", fg=MUTED
            )
        elif self.submit_pending:
            self._set_submit_state("正在提交本题…", YELLOW)
            self.hint.configure(text=f"第 {self.batch_index + 1}/{total} 题 · 等待服务端确认", fg=YELLOW)
        else:
            self._set_submit_state(self._idle_prompt(), MUTED)
            self.hint.configure(
                text=(
                    f"第 {self.batch_index + 1}/{total} 题 · 已答 {answered}/{total} 题，"
                    "可翻题修改，答完后点「提交全部答案」"
                ),
                fg=MUTED,
            )

    def _refresh_batch_nav(self) -> None:
        if not self.batch_questions:
            self.batch_nav.pack_forget()
            return
        if not self.batch_nav.winfo_manager():
            self.batch_nav.pack(fill="x", padx=18, pady=(0, 4), before=self.stem_label)
        total = len(self.batch_questions)
        self.batch_pos_label.configure(text=f"第 {self.batch_index + 1} / {total} 题")
        self.prev_button.configure(state="normal" if self.batch_index > 0 else "disabled")
        self.next_button.configure(
            state="normal" if self.batch_index + 1 < total else "disabled"
        )

    def _send_batch_submit(self) -> None:
        """「提交全部答案」：把已作答且未计票的题逐条发送，服务端按 qid 去重。"""
        if not self.joined or not self.batch_questions:
            return
        if self.question_closed or self._deadline_passed or self._batch_submitting:
            return
        candidates = [
            str(item.get("qid"))
            for item in self.batch_questions
            if self._batch_has_answer(str(item.get("qid")))
            and str(item.get("qid")) not in self.batch_submitted
        ]
        total = len(self.batch_questions)
        if not candidates:
            self._set_submit_state("本批暂无可提交的答案：请先作答", MUTED)
            return
        if len(candidates) < total and not self._batch_confirm_submit:
            self._batch_confirm_submit = True
            self._refresh_submit_button()
            self._set_submit_state(
                f"还有 {total - len(candidates)} 题未作答，再次点击「提交全部」将只提交已答的 "
                f"{len(candidates)} 题",
                YELLOW,
            )
            return
        self._batch_confirm_submit = False
        self._batch_submitting = True
        self._batch_pending_qids = set()
        sent = 0
        for qid in candidates:
            answer = self.batch_answers[qid]["answer"]
            ok = self.client.send(
                messages.make(
                    messages.SUBMIT,
                    self.room_id,
                    qid=qid,
                    answer=answer,
                    nonce=uuid.uuid4().hex,
                    local_ts=messages.now_ts(),
                )
            )
            if not ok:
                break
            sent += 1
            self._batch_pending_qids.add(qid)
        self._refresh_submit_button()
        if sent < len(candidates):
            # 连接中断：已发出的等确认，未发出的可恢复后再次点击
            self._batch_submitting = False
            self._batch_pending_qids.clear()
            self._cancel_batch_submit_timer()
            self._set_submit_state("提交发送失败：连接已断开，恢复后请再次点击「提交全部」", RED)
            self.hint.configure(text="网络中断：未提交成功的题可稍后重试（服务端会自动去重）", fg=RED)
            return
        self._set_submit_state(f"提交中：已发送 {sent} 题，等待服务端确认…", YELLOW)
        self.hint.configure(text=f"本批共 {total} 题，已提交 {sent} 题；请等待确认", fg=MUTED)
        self._arm_batch_submit_timer()

    def _arm_batch_submit_timer(self) -> None:
        self._cancel_batch_submit_timer()
        self._batch_timer = self.root.after(BATCH_ACK_TIMEOUT_MS, self._on_batch_submit_timeout)

    def _cancel_batch_submit_timer(self) -> None:
        if self._batch_timer is not None:
            try:
                self.root.after_cancel(self._batch_timer)
            except tk.TclError:
                pass
            self._batch_timer = None

    def _on_batch_submit_timeout(self) -> None:
        self._batch_timer = None
        if not self._batch_submitting:
            return
        missing = len(self._batch_pending_qids)
        self._batch_submitting = False
        self._batch_pending_qids.clear()
        self._set_submit_state(
            f"提交确认超时：{missing} 题未收到确认，可再次点「提交全部」（服务端自动去重）", RED
        )
        self.hint.configure(text="网络较慢：已计票的题会保留，未确认的题可重试", fg=YELLOW)
        self._refresh_submit_button()

    def _on_batch_confirmed(self, qid: str) -> None:
        """批量题收到 ACK/DUP：记为该题已计票，全部在途确认后结束本轮提交。"""
        self.batch_submitted.add(qid)
        was_pending = qid in self._batch_pending_qids
        self._batch_pending_qids.discard(qid)
        if was_pending and not self._batch_pending_qids and self._batch_submitting:
            self._batch_submitting = False
            self._cancel_batch_submit_timer()
            done = sum(
                1 for item in self.batch_questions if str(item.get("qid")) in self.batch_submitted
            )
            self._set_submit_state(
                f"本批已提交 {done}/{len(self.batch_questions)} 题，等待老师收卷", GREEN
            )
            self.hint.configure(text="已提交全部已作答的题；等待老师收卷", fg=GREEN)
        if qid == self.current_qid:
            self.submitted = True
            self.submit_pending = False
            self.resubmitting = False
            if self.qtype == messages.Q_FILL:
                self.fill_entry.configure(state="disabled")
            self._repaint_options()
        self._refresh_submit_button()

    def _on_q_started(self, msg: dict) -> None:
        self.current_qid = msg["qid"]
        self.question_closed = False
        self.submitted = False
        self.submit_pending = False
        self.selected = ""
        self.selected_keys = set()
        self._confirm_armed = False
        self.fill_var.set("")
        self.fill_entry.configure(state="normal")
        self.qtype = msg.get("qtype") or messages.Q_SINGLE
        # 重连时服务端补发的 Q_STARTED 会重置选择：用本地 pending 回填（§2.5）
        pending = self.pending.load() if self.pending else None
        if pending is not None and pending.get("qid") == msg["qid"]:
            answer = pending.get("answer")
            if isinstance(answer, list):
                self.selected_keys = {str(item) for item in answer}
            elif self.qtype == messages.Q_FILL:
                self.fill_var.set(str(answer or "")[:40])
            else:
                self.selected = str(answer or "")
                self.selected_keys = {self.selected} if self.selected else set()
            if pending.get("state") == "sent":
                self.submit_pending = True  # 等 RESYNC_STATE 判定已计票 / 补交
        elif pending is not None and self.pending is not None:
            self.pending.clear("new_question")
        self.correct_answer = ""
        self._deadline_notified = False
        self._deadline_passed = False
        self.current_options = [str(x) for x in msg.get("options") or []]
        self.qid_badge.configure(text=msg["qid"], fg=ACCENT)
        self.stem_label.configure(text=msg["stem"], fg=FG)
        for idx, letter in enumerate(("A", "B", "C", "D")):
            _row, _letter_label, text_label, _mark = self.option_rows[letter]
            text_label.configure(text=self.current_options[idx] if idx < len(self.current_options) else "—")
        self._layout_for_qtype()
        if self.selected_keys:
            self.selected_label.configure(text=f"已选 {self._answer_text()}（本地缓存）", fg=ACCENT)
        elif self.qtype == messages.Q_FILL and self.fill_var.get():
            self.selected_label.configure(text="已填（本地缓存）", fg=ACCENT)
        else:
            self.selected_label.configure(text="未选择", fg=MUTED)
        self.remaining_ms = max(0, int(msg["deadline_ts"]) - int(msg["server_ts"]))
        self.countdown_anchor = time.monotonic()
        self._repaint_options()
        self._refresh_submit_button()
        if self.submit_pending:
            self._set_submit_state("连接已恢复，正在确认本题提交状态…", YELLOW)
        else:
            self._set_submit_state(self._idle_prompt(), MUTED)
        self._set_status(f"收到题目 {msg['qid']}", GREEN, ACCENT_DARK)
        self.hint.configure(text=self._idle_hint(), fg=MUTED)

    def _layout_for_qtype(self) -> None:
        """按题型切换控件：fill 隐藏选项行显示输入框，single/multi 反之。"""
        if self.qtype == messages.Q_FILL:
            self.options_frame.pack_forget()
            self.fill_frame.pack(fill="x", padx=18, pady=(0, 10), before=self.submit_state)
        else:
            self.fill_frame.pack_forget()
            if not self.options_frame.winfo_manager():
                self.options_frame.pack(fill="x", padx=18, pady=(0, 10), before=self.submit_state)

    def _idle_prompt(self) -> str:
        if self.qtype == messages.Q_MULTI:
            return "可多选；选好后点「提交答案」（选 2 项以上需二次确认）"
        if self.qtype == messages.Q_FILL:
            return "请输入答案后按 Enter 或点「提交答案」（上限 40 字）"
        return "请选择一个答案后提交"

    def _idle_hint(self) -> str:
        if self.qtype == messages.Q_MULTI:
            return "题目已到达；可点击多个选项，再点「提交答案」"
        if self.qtype == messages.Q_FILL:
            return "题目已到达；在输入框作答，Enter 直接提交"
        return "题目已到达；点击选项选中后点「提交答案」"

    def _on_ack(self, msg: dict) -> None:
        qid = str(msg.get("qid") or "")
        if self.batch_questions and self._is_batch_qid(qid):
            self._on_batch_confirmed(qid)
            return
        is_current = (not qid) or qid == self.current_qid
        was_resubmitting = self.resubmitting
        if is_current:
            self._cancel_submit_timer()
            self.submit_pending = False
            self.resubmitting = False
            self.submitted = True
        pending = self.pending.load() if self.pending else None
        if self.pending is not None and (
            pending is None or not qid or str(pending.get("qid")) == qid
        ):
            # 只清该确认对应的缓存：迟到确认不得抹掉当前题的 pending
            self.pending.clear("ack")
        if not is_current:
            log.info("忽略迟到 SUBMIT_ACK qid=%s current=%s", qid, self.current_qid or "-")
            return
        self._set_submit_state("补交成功（已计票）" if was_resubmitting else "已提交（已计票）", GREEN)
        self._refresh_submit_button()
        self.hint.configure(text=f"服务端序号 {msg.get('server_seq')}；等待老师收卷", fg=MUTED)

    def _on_dup(self, msg: dict) -> None:
        qid = str(msg.get("qid") or "")
        if self.batch_questions and self._is_batch_qid(qid):
            self._on_batch_confirmed(qid)
            return
        is_current = (not qid) or qid == self.current_qid
        was_resubmitting = self.resubmitting
        if is_current:
            self.submit_pending = False
            self.resubmitting = False
            self.submitted = True
        pending = self.pending.load() if self.pending else None
        if self.pending is not None and (
            pending is None or not qid or str(pending.get("qid")) == qid
        ):
            self.pending.clear("dup")  # 已计过票，视为补交成功
        if not is_current:
            log.info("忽略迟到 SUBMIT_DUP qid=%s current=%s", qid, self.current_qid or "-")
            return
        self._set_submit_state(
            "补交完成：本题已计票（未重复计）" if was_resubmitting else "已计过一次，本次未重复计票",
            YELLOW,
        )
        self._refresh_submit_button()
        self.hint.configure(text="同一题只计首次提交；可等待老师收卷", fg=MUTED)

    def _on_q_closed(self, msg: dict) -> None:
        qid = str(msg.get("qid") or "")
        if self.batch_questions and self._is_batch_qid(qid):
            # 批量题：整批同时收卷；记录每题标准答案，保留翻题条供学生回看
            self.batch_closed[qid] = str(msg.get("correct") or "")
            self.question_closed = True
            self._batch_submitting = False
            self._batch_pending_qids.clear()
            self._cancel_batch_submit_timer()
            if self.pending is not None:
                self.pending.clear("q_closed")
            if qid == self.current_qid:
                self._set_status(f"{qid} 已收卷", GREEN, ACCENT_DARK)
                self._show_batch_question()
            return
        # 只处理「当前题目」的收卷：没有 Q_STARTED 上下文时（如加入前老师从未发题），
        # 任何 Q_CLOSED 都不应把界面画成「已收卷 / 本题未提交 / 正确答案」。
        if not self.current_qid or msg.get("qid") != self.current_qid:
            log.info(
                "忽略非当前题目的 Q_CLOSED qid=%s current=%s",
                msg.get("qid"),
                self.current_qid or "-",
            )
            return
        self.question_closed = True
        self.submit_pending = False
        self.resubmitting = False
        if self.pending is not None:
            self.pending.clear("q_closed")
        self.correct_answer = msg["correct"]
        self.countdown_label.configure(text="已收卷", fg=MUTED)
        self._set_status(f"{msg['qid']} 已收卷", GREEN, ACCENT_DARK)
        self._repaint_options()
        self._refresh_submit_button()
        if self.qtype == messages.Q_FILL:
            self.fill_entry.configure(state="disabled")
            answer_text = f"标准答案「{self.correct_answer}」"
        else:
            answer_text = f"正确答案 {self.correct_answer}"
        if self.submitted:
            self._set_submit_state(f"已收卷 · 你的提交已计票 · {answer_text}", GREEN)
        else:
            self._set_submit_state(f"已收卷 · 本题未提交 · {answer_text}", RED)
        self.hint.configure(text=f"{answer_text}；等待老师发下一题", fg=GREEN)

    # ------------------------------------------------------------------ 作答
    def _toggle_option(self, letter: str) -> None:
        if not self.joined or self.question_closed or self.submit_pending:
            return
        if self.batch_questions:
            if self._batch_submitting or self.current_qid in self.batch_submitted:
                return
        elif self.submitted:
            return
        if ("A", "B", "C", "D").index(letter) >= len(self.current_options):
            return
        if self.qtype == messages.Q_MULTI:
            if letter in self.selected_keys:
                self.selected_keys.discard(letter)
            elif len(self.selected_keys) < 4:
                self.selected_keys.add(letter)
        else:
            self.selected_keys = {letter}
            self.selected = letter
        self._confirm_armed = False
        picked = self._answer_text()
        self.selected_label.configure(text=f"已选 {picked}" if picked else "未选择", fg=ACCENT if picked else MUTED)
        self._repaint_options()
        if self.batch_questions:
            self._remember_batch_answer()
        self._refresh_submit_button()
        if picked:
            self._set_submit_state(
                f"已选择 {picked}，可继续翻题，答完后一并提交"
                if self.batch_questions
                else f"已选择 {picked}，确认后点「提交答案」",
                ACCENT,
            )
        else:
            self._set_submit_state(self._idle_prompt(), MUTED)

    def _on_fill_changed(self, *_args) -> None:
        text = self.fill_var.get()
        if len(text) > 40:
            self.fill_var.set(text[:40])
            text = text[:40]
        self.fill_count.configure(text=f"{len(text)}/40")
        if self.question_closed or self.submit_pending:
            return
        if self.batch_questions:
            if self._batch_submitting or self.current_qid in self.batch_submitted:
                return
        elif self.submitted:
            return
        self._confirm_armed = False
        self.selected_label.configure(text="已填写" if text.strip() else "未填写", fg=ACCENT if text.strip() else MUTED)
        if self.batch_questions:
            self._remember_batch_answer()
        self._refresh_submit_button()

    def _on_fill_enter(self) -> None:
        """填空回车：单题模式直接提交；批量模式只保存草稿，避免误触发整批提交。"""
        if self.batch_questions:
            self._remember_batch_answer()
            return
        self._send_submit()

    def _answer_payload(self):
        """提交给服务端的 answer：single → str、multi → list[str]、fill → 文本。"""
        if self.qtype == messages.Q_MULTI:
            return sorted(self.selected_keys)
        if self.qtype == messages.Q_FILL:
            return self.fill_var.get().strip()
        return next(iter(self.selected_keys), "")

    def _answer_text(self) -> str:
        payload = self._answer_payload()
        if isinstance(payload, list):
            return ",".join(payload)
        return str(payload or "")

    def _has_answer(self) -> bool:
        payload = self._answer_payload()
        if isinstance(payload, list):
            return 1 <= len(payload) <= 4
        return bool(str(payload).strip())

    def _correct_keys(self) -> set[str]:
        return {part.strip() for part in self.correct_answer.split(",") if part.strip()}

    def _paint_option(self, letter: str, mode: str, mark: str = "") -> None:
        row, letter_label, text_label, mark_label = self.option_rows[letter]
        fills = {
            "idle": (CARD_ALT, ACCENT, FG),
            "selected": ("#0e4a5c", ACCENT, "#ffffff"),
            "correct": ("#14532d", GREEN, "#dcfce7"),
            "dim": ("#18202f", "#6b819f", "#6b819f"),
        }
        bg, letter_fg, text_fg = fills[mode]
        row.configure(bg=bg, highlightbackground=bg)
        letter_label.configure(bg=bg, fg=letter_fg)
        text_label.configure(bg=bg, fg=text_fg)
        mark_label.configure(bg=bg, fg=letter_fg, text=mark)

    def _repaint_options(self) -> None:
        correct_keys = self._correct_keys()
        for letter in self.option_rows:
            if self.question_closed:
                mode = "correct" if letter in correct_keys else "dim"
                mark = "正确答案" if letter in correct_keys else ""
            elif letter in self.selected_keys:
                mode, mark = "selected", "已选"
            elif not self.current_options:
                mode, mark = "dim", ""
            else:
                mode, mark = "idle", ""
            self._paint_option(letter, mode, mark)

    def _refresh_submit_button(self) -> None:
        if self.batch_questions:
            self._refresh_batch_submit_button()
            return
        if self.submitted:
            self.submit_button.configure(state="disabled", text="已提交", bg=BG, fg=MUTED)
            return
        if self.submit_pending:
            self.submit_button.configure(state="disabled", text="提交中…", bg=BG, fg=YELLOW)
            return
        can = self.joined and not self.question_closed and not self._deadline_passed and self._has_answer()
        label = "提交答案"
        if can and self._confirm_armed and self.qtype == messages.Q_MULTI:
            label = f"确认提交 {len(self.selected_keys)} 项"
        self.submit_button.configure(
            state="normal" if can else "disabled",
            text=label,
            bg=ACCENT if can else BG,
            fg=ACCENT_DARK if can else MUTED,
        )

    def _refresh_batch_submit_button(self) -> None:
        """批量题主按钮：始终是「提交全部答案」，并显示已答/总题数。"""
        total = len(self.batch_questions)
        answered = sum(1 for item in self.batch_questions if self._batch_has_answer(str(item.get("qid"))))
        pending = [
            str(item.get("qid"))
            for item in self.batch_questions
            if self._batch_has_answer(str(item.get("qid")))
            and str(item.get("qid")) not in self.batch_submitted
        ]
        if self._batch_submitting:
            label, enabled = "提交中…", False
        elif self.question_closed:
            label, enabled = "已收卷", False
        elif self._deadline_passed:
            label, enabled = "已过截止时间", False
        elif not pending:
            label = "已全部提交" if answered == total else f"已提交 {answered}/{total} 题"
            enabled = False
        elif answered == 0:
            label, enabled = "提交全部答案", False
        elif self._batch_confirm_submit:
            label = f"确认提交 {len(pending)} 题（还有 {total - len(pending)} 题未答）"
            enabled = True
        else:
            label, enabled = f"提交全部答案（已答 {answered}/{total}）", True
        enabled = enabled and self.joined
        self.submit_button.configure(
            state="normal" if enabled else "disabled",
            text=label,
            bg=ACCENT if enabled else BG,
            fg=ACCENT_DARK if enabled else MUTED,
        )

    def _send_submit(self) -> None:
        if self.batch_questions:
            self._send_batch_submit()
            return
        if (
            not self.joined
            or self.question_closed
            or self._deadline_passed
            or self.submit_pending
            or not self._has_answer()
        ):
            return
        if self.qtype == messages.Q_MULTI and len(self.selected_keys) >= 2 and not self._confirm_armed:
            # 多选二次确认：第一次点把按钮切为「确认提交 N 项」，再点才真正发送
            self._confirm_armed = True
            self._refresh_submit_button()
            self._set_submit_state(
                f"已选 {self._answer_text()}（共 {len(self.selected_keys)} 项），再次点击确认提交", YELLOW
            )
            return
        answer = self._answer_payload()
        self._confirm_armed = False
        self.submit_pending = True
        self.resubmitting = False
        self._refresh_submit_button()
        self._set_submit_state("提交中…", YELLOW)
        nonce = uuid.uuid4().hex
        if self.pending is not None:
            existing = self.pending.load()
            if existing and existing.get("qid") == self.current_qid and existing.get("nonce"):
                nonce = str(existing["nonce"])
            try:
                # 先落盘再发送：发送失败或进程被杀，下次重连仍能补交
                self.pending.save(
                    qid=self.current_qid,
                    qtype=self.qtype,
                    answer=answer,
                    state="sent",
                    nonce=nonce,
                )
            except (OSError, ValueError) as exc:
                log.warning("PENDING_DISK_FAIL 学生端写盘失败，退化为内存态: %s", exc)
        sent = self.client.send(
            messages.make(
                messages.SUBMIT,
                self.room_id,
                qid=self.current_qid,
                answer=answer,
                nonce=nonce,
                local_ts=messages.now_ts(),
            )
        )
        if not sent:
            self.submit_pending = False
            self._set_submit_state("提交发送失败：连接已断开，下次重连自动补交", RED)
            self._refresh_submit_button()
            return
        # v1.23：单题提交也要有确认超时。服务端 1011/1012 之外的情况（丢包、被限流吞掉）
        # 以前会让按钮永远停在「提交中…」，学生只能重开客户端。超时后放开按钮，允许重试。
        self._cancel_submit_timer()
        self._submit_timer = self.root.after(SUBMIT_ACK_TIMEOUT_MS, self._on_submit_timeout)

    def _cancel_submit_timer(self) -> None:
        if self._submit_timer is not None:
            try:
                self.root.after_cancel(self._submit_timer)
            except tk.TclError:
                pass
            self._submit_timer = None

    def _on_submit_timeout(self) -> None:
        self._submit_timer = None
        if not self.submit_pending:
            return
        self.submit_pending = False
        self.resubmitting = False
        self._set_submit_state("等待确认超时：可再次点「提交答案」重试", YELLOW)
        self._refresh_submit_button()

    def _set_submit_state(self, text: str, fg: str) -> None:
        self.submit_state.configure(text=text, fg=fg)

    def _set_status(self, text: str, fg: str, bg: str) -> None:
        self.status.configure(text=text, fg=fg, bg=bg)

    def _update_countdown(self) -> None:
        if not self.current_qid or self.question_closed:
            return
        elapsed_ms = int((time.monotonic() - self.countdown_anchor) * 1000)
        remaining = self.remaining_ms - elapsed_ms
        if remaining <= 0:
            self.countdown_label.configure(text="已截止", fg=MUTED)
            if not self._deadline_notified:
                self._deadline_notified = True
                # G-3：截止后本地不再允许提交，避免按钮可点却必然被 1005 拒绝
                self._deadline_passed = True
                self.submit_pending = False
                if self._has_answer() and not self.submitted:
                    self._set_submit_state("已截止：老师收卷前无法再提交", RED)
                self._refresh_submit_button()
            return
        minutes, seconds = divmod(remaining // 1000, 60)
        color = YELLOW if remaining > 10_000 else RED
        self.countdown_label.configure(text=f"{minutes:02d}:{seconds:02d}", fg=color)

    def _on_close(self) -> None:
        self.client.close()
        self.root.destroy()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ClassLive 学生端")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG))
    parser.add_argument("--room", default="", help="房间标识（默认取 config.room.room_id）")
    parser.add_argument(
        "--code",
        default="",
        help="可选课堂口令（服务端配置 student.code 时必填；缺省读 config.student.code）",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    config = load_config(args.config)
    if args.code:
        config.setdefault("student", {})["code"] = args.code
    root = tk.Tk()
    StudentApp(root, config, room_id=args.room or None)
    root.mainloop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
