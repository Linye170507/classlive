"""SQLite 持久化：唯一索兜底幂等，全部写操作由单一线程串行执行。

写线程模型（对应文档 2.3 / 4.2）：
- 主线程/连接线程只把 SQL 任务放进 queue；
- db-writer 线程独占 sqlite3.Connection，串行执行，彻底避免 database is locked；
- insert_submission 通过 Event 同步等待写结果，返回 True=首次写入、False=重复。
"""

from __future__ import annotations

import ast
import json
import logging
import queue
import sqlite3
import threading
import time
from pathlib import Path

log = logging.getLogger("classlive.store")


def _now_ts() -> int:
    """当前 UTC 毫秒时间戳。"""
    return int(time.time() * 1000)


def encode_answer(answer: str | list[str]) -> str:
    """序列化写库的唯一入口（方案 §2.5）。

    - multi → `["A","C"]`（排序去重后紧凑 JSON）
    - single / fill → 原文字符串（fill 已 strip、≤40）
    """
    if isinstance(answer, list):
        keys = sorted({str(item) for item in answer})
        return json.dumps(keys, separators=(",", ":"), ensure_ascii=False)
    return answer


def _decode_answer(raw: str):
    """反序列化：JSON 数组与旧版 Python repr 数组都还原为 list，其余原样返回。

    旧库可能用 `['A','B']`（单引号 repr）写入多选答案，json.loads 解析失败后
    会退化为字符串，导致统计/CSV 把多选当文本。这里用 ast.literal_eval 做只读兜底，
    不需要改写历史库；非「全字符串列表」一律保持原字符串，避免填空题误判。
    """
    if not isinstance(raw, str) or not raw.startswith("["):
        return raw
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        try:
            value = ast.literal_eval(raw)
        except (ValueError, SyntaxError):
            return raw
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return sorted(set(value))
    return raw


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rooms (
    room_id     TEXT PRIMARY KEY,
    title       TEXT NOT NULL,
    state       TEXT NOT NULL,
    created_at  INTEGER NOT NULL,
    -- v1.18：房间归属（创建者）。内置房间为空串，表示任何人都不允许删除
    owner_id    TEXT NOT NULL DEFAULT '',
    owner_name  TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS questions (
    room_id      TEXT NOT NULL,
    qid          TEXT NOT NULL,
    stem         TEXT NOT NULL,
    options_json TEXT NOT NULL,
    correct      TEXT NOT NULL,
    duration_s   INTEGER NOT NULL,
    state        TEXT NOT NULL,
    started_at   INTEGER,
    closed_at    INTEGER,
    PRIMARY KEY (room_id, qid)
);

-- 教师上传的自定义题目：与 config.json 题目共存，重启后据此恢复题面
CREATE TABLE IF NOT EXISTS custom_questions (
    room_id      TEXT NOT NULL,
    qid          TEXT NOT NULL,
    qtype        TEXT NOT NULL,
    stem         TEXT NOT NULL,
    options_json TEXT NOT NULL,
    correct      TEXT NOT NULL,
    accept_json  TEXT NOT NULL DEFAULT '[]',
    duration_s   INTEGER NOT NULL,
    created_at   INTEGER NOT NULL,
    PRIMARY KEY (room_id, qid)
);

-- 教师对任意题目的修改与删除（config 内置题也适用）：deleted=1 为墓碑
CREATE TABLE IF NOT EXISTS question_edits (
    room_id      TEXT NOT NULL,
    qid          TEXT NOT NULL,
    deleted      INTEGER NOT NULL DEFAULT 0,
    qtype        TEXT NOT NULL DEFAULT 'single',
    stem         TEXT NOT NULL DEFAULT '',
    options_json TEXT NOT NULL DEFAULT '[]',
    correct      TEXT NOT NULL DEFAULT '',
    accept_json  TEXT NOT NULL DEFAULT '[]',
    duration_s   INTEGER NOT NULL DEFAULT 60,
    PRIMARY KEY (room_id, qid)
);

CREATE TABLE IF NOT EXISTS submissions (
    room_id    TEXT NOT NULL,
    qid        TEXT NOT NULL,
    student_id TEXT NOT NULL,
    answer     TEXT NOT NULL,
    nonce      TEXT NOT NULL,
    submit_ts  INTEGER NOT NULL,
    seq        INTEGER NOT NULL,
    is_correct INTEGER,
    score      REAL,
    UNIQUE (room_id, qid, student_id)
);

CREATE INDEX IF NOT EXISTS idx_submissions_qid ON submissions (room_id, qid);

CREATE TABLE IF NOT EXISTS students (
    room_id    TEXT NOT NULL,
    student_id TEXT NOT NULL,
    nickname   TEXT NOT NULL,
    first_seen INTEGER NOT NULL,
    last_seen  INTEGER NOT NULL,
    PRIMARY KEY (room_id, student_id)
);

CREATE TABLE IF NOT EXISTS events (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    room_id    TEXT NOT NULL,
    qid        TEXT NOT NULL DEFAULT '',
    student_id TEXT NOT NULL DEFAULT '',
    kind       TEXT NOT NULL,
    ts         INTEGER NOT NULL,
    detail     TEXT NOT NULL DEFAULT '{}'
);

CREATE INDEX IF NOT EXISTS idx_events_room_ts ON events (room_id, ts);
CREATE INDEX IF NOT EXISTS idx_events_qid_kind ON events (room_id, qid, kind);

-- v1.19：房间删除墓碑。内置房间（config.room / config.rooms[]）被教师删掉后，
-- 重启时不能按 config 重新建出来，否则「删除内置房间」永远不生效。
-- 教师再次用同一 room_id 建房时清除该行。
CREATE TABLE IF NOT EXISTS room_tombstones (
    room_id    TEXT PRIMARY KEY,
    deleted_at INTEGER NOT NULL
);

-- v1.23 聊天记录：`thread_id` 只记 room / dm:<student_id>，房间维度由 room_id 列承担，
-- 这样 ROOM_CLOSE 归档只需 UPDATE room_id，不必改写字符串前缀。
CREATE TABLE IF NOT EXISTS chat_messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    room_id     TEXT NOT NULL,
    seq         INTEGER NOT NULL,
    scope       TEXT NOT NULL,
    thread_id   TEXT NOT NULL,
    sender_id   TEXT NOT NULL,
    sender_name TEXT NOT NULL,
    sender_role TEXT NOT NULL,
    to_id       TEXT NOT NULL DEFAULT '',
    text        TEXT NOT NULL,
    mentions    TEXT NOT NULL DEFAULT '',
    anonymous   INTEGER NOT NULL DEFAULT 0,
    ts          INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_chat_room_seq ON chat_messages (room_id, seq);
CREATE INDEX IF NOT EXISTS idx_chat_thread ON chat_messages (room_id, thread_id, seq);

-- v1.23 房间级聊天设置（当前只有全员禁言）
CREATE TABLE IF NOT EXISTS room_chat_settings (
    room_id  TEXT PRIMARY KEY,
    mute_all INTEGER NOT NULL DEFAULT 0
);

-- v1.23 单人禁言名单
CREATE TABLE IF NOT EXISTS chat_mutes (
    room_id    TEXT NOT NULL,
    student_id TEXT NOT NULL,
    PRIMARY KEY (room_id, student_id)
);
"""

# 状态/题面写路径的 SQL 常量：单条写入与事务写入共用，避免两处口径漂移。
SQL_SAVE_ROOM = (
    "INSERT INTO rooms (room_id, title, state, created_at, owner_id, owner_name) "
    "VALUES (?, ?, ?, ?, ?, ?) "
    "ON CONFLICT(room_id) DO UPDATE SET title = excluded.title, state = excluded.state, "
    "owner_id = CASE WHEN rooms.owner_id = '' THEN excluded.owner_id ELSE rooms.owner_id END, "
    "owner_name = CASE WHEN rooms.owner_name = '' THEN excluded.owner_name ELSE rooms.owner_name END"
)
SQL_SAVE_QUESTION_STATE = (
    "INSERT INTO questions "
    "(room_id, qid, stem, options_json, correct, duration_s, state, started_at, closed_at) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
    "ON CONFLICT(room_id, qid) DO UPDATE SET "
    "stem = excluded.stem, options_json = excluded.options_json, "
    "correct = excluded.correct, duration_s = excluded.duration_s, "
    "state = excluded.state, started_at = excluded.started_at, closed_at = excluded.closed_at"
)
SQL_SAVE_CUSTOM_QUESTION = (
    "INSERT INTO custom_questions "
    "(room_id, qid, qtype, stem, options_json, correct, accept_json, duration_s, created_at) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
    "ON CONFLICT(room_id, qid) DO UPDATE SET "
    "qtype = excluded.qtype, stem = excluded.stem, options_json = excluded.options_json, "
    "correct = excluded.correct, accept_json = excluded.accept_json, "
    "duration_s = excluded.duration_s"
)
SQL_SAVE_QUESTION_EDIT = (
    "INSERT INTO question_edits "
    "(room_id, qid, deleted, qtype, stem, options_json, correct, accept_json, duration_s) "
    "VALUES (?, ?, 0, ?, ?, ?, ?, ?, ?) "
    "ON CONFLICT(room_id, qid) DO UPDATE SET "
    "deleted = 0, qtype = excluded.qtype, stem = excluded.stem, "
    "options_json = excluded.options_json, correct = excluded.correct, "
    "accept_json = excluded.accept_json, duration_s = excluded.duration_s"
)


class Store:
    def __init__(self, db_path: str | Path):
        self.db_path = str(db_path)
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._queue: queue.Queue = queue.Queue()
        self._ready = threading.Event()
        self._init_error: BaseException | None = None
        self._closed = False
        self._writer_alive = True
        self._dropped_events = 0
        self._thread = threading.Thread(target=self._writer_loop, name="db-writer", daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout=10.0):
            raise RuntimeError("SQLite 写线程初始化超时")
        if self._init_error is not None:
            raise RuntimeError(f"SQLite 初始化失败: {self._init_error}") from self._init_error

    @staticmethod
    def _migrate(conn: sqlite3.Connection) -> None:
        """幂等迁移：旧库补 `is_correct` / `score` / `owner_*` 列（新库建表 SQL 已带）。"""
        columns = {row[1] for row in conn.execute("PRAGMA table_info(submissions)").fetchall()}
        if "is_correct" not in columns:
            conn.execute("ALTER TABLE submissions ADD COLUMN is_correct INTEGER")
        if "score" not in columns:
            conn.execute("ALTER TABLE submissions ADD COLUMN score REAL")
        room_columns = {row[1] for row in conn.execute("PRAGMA table_info(rooms)").fetchall()}
        if "owner_id" not in room_columns:
            conn.execute("ALTER TABLE rooms ADD COLUMN owner_id TEXT NOT NULL DEFAULT ''")
        if "owner_name" not in room_columns:
            conn.execute("ALTER TABLE rooms ADD COLUMN owner_name TEXT NOT NULL DEFAULT ''")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_rooms_owner ON rooms (owner_id)")

    def _writer_loop(self) -> None:
        conn: sqlite3.Connection | None = None
        normal_exit = False
        try:
            conn = sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None, check_same_thread=False)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.executescript(SCHEMA_SQL)
            self._migrate(conn)
        except BaseException as exc:  # 初始化失败必须让主线程感知
            self._init_error = exc
            self._writer_alive = False
            self._ready.set()
            if conn is not None:
                conn.close()
            return

        self._ready.set()
        try:
            while True:
                task = self._queue.get()
                if task is None:
                    self._queue.task_done()
                    normal_exit = True
                    break
                sql, params, fetch, event, box, many = task
                if box is not None and box.get("expired"):
                    # G8：调用方已超时放弃，晚到的写任务不得再执行（否则成为「幽灵写」）
                    log.warning("丢弃已超时的写任务（sql=%.60s）", str(sql))
                    if event is not None:
                        event.set()
                    self._queue.task_done()
                    continue
                try:
                    if many == "tx":
                        conn.execute("BEGIN")
                        try:
                            for stmt, stmt_params in sql:
                                conn.execute(stmt, stmt_params)
                            conn.execute("COMMIT")
                            if box is not None:
                                box["result"] = len(sql)
                        except BaseException:
                            try:
                                conn.execute("ROLLBACK")
                            except Exception:
                                log.warning("SQLite 事务回滚失败", exc_info=True)
                            raise
                    elif many:
                        # B2：executemany 在 isolation_level=None 下逐条自动提交，
                        # 中途失败会留下「写了一半」的判分。这里显式包一层事务。
                        conn.execute("BEGIN")
                        try:
                            cursor = conn.executemany(sql, params)
                            conn.execute("COMMIT")
                            if box is not None:
                                box["result"] = cursor.rowcount
                        except BaseException:
                            try:
                                conn.execute("ROLLBACK")
                            except Exception:
                                log.warning("SQLite 批量事务回滚失败", exc_info=True)
                            raise
                    else:
                        cursor = conn.execute(sql, params)
                        if box is not None:
                            box["result"] = cursor.fetchall() if fetch else cursor.rowcount
                        if not fetch:
                            conn.commit()
                except BaseException as exc:
                    if box is not None:
                        box["error"] = exc
                    else:
                        # 审计写（event=None）失败只告警，绝不影响业务路径
                        log.warning("审计事件写入失败: %s", exc)
                finally:
                    if event is not None:
                        event.set()
                    self._queue.task_done()
        except BaseException:
            # 线程级异常（如内存耗尽）会让后续所有写入静默排队，必须显式上报
            log.exception("db-writer 线程异常退出：此后写入（含审计事件）将无法落库")
        finally:
            self._writer_alive = False
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    log.warning("db-writer 关闭 SQLite 连接失败", exc_info=True)
            if not normal_exit and not self._closed:
                log.error("db-writer 非正常终止：审计链可能不完整，请检查上方异常")

    def _wait_result(self, event: threading.Event, box: dict, what: str):
        """等待写线程结果；超时则把任务标记为过期并抛 TimeoutError。

        G8：仅抛异常不够——任务仍在队列里，稍后照常执行会让调用方与 DB 不一致。
        `expired` 标记让 db-writer 在执行前跳过它（极窄的执行边界竞态无法消除，
        因此业务侧仍应以 DB 为准）。
        """
        if not event.wait(timeout=5.0):
            box["expired"] = True
            raise TimeoutError(f"SQLite {what}超时")
        if "error" in box:
            raise box["error"]
        return box.get("result")

    def _run(self, sql: str, params: tuple, *, fetch: bool = False):
        if self._closed:
            raise RuntimeError("Store 已关闭")
        event = threading.Event()
        box: dict = {}
        self._queue.put((sql, params, fetch, event, box, False))
        return self._wait_result(event, box, "写任务")

    def _run_many(self, sql: str, params_seq: list[tuple]) -> int:
        """单事务 executemany（回填专用）；返回受影响行数。"""
        if self._closed:
            raise RuntimeError("Store 已关闭")
        event = threading.Event()
        box: dict = {}
        self._queue.put((sql, params_seq, False, event, box, True))
        return int(self._wait_result(event, box, "批量写任务") or 0)

    def _run_tx(self, statements: list[tuple[str, tuple]]) -> int:
        """单事务执行多条语句（归档/题目写入专用）；任一条失败全部回滚。"""
        if self._closed:
            raise RuntimeError("Store 已关闭")
        event = threading.Event()
        box: dict = {}
        self._queue.put((statements, (), False, event, box, "tx"))
        return int(self._wait_result(event, box, "事务写任务") or 0)

    def insert_submission(
        self,
        room_id: str,
        qid: str,
        student_id: str,
        answer: str | list[str],
        nonce: str,
        submit_ts: int,
        seq: int,
        *,
        is_correct: bool | None = None,
        score: float | None = None,
    ) -> bool:
        """True = 首次写入；False = 命中 UNIQUE(room_id,qid,student_id)，即重复提交。"""
        sql = (
            "INSERT OR IGNORE INTO submissions "
            "(room_id, qid, student_id, answer, nonce, submit_ts, seq, is_correct, score) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        correct_value = None if is_correct is None else int(bool(is_correct))
        score_value = None if score is None else max(0.0, min(1.0, float(score)))
        rowcount = self._run(
            sql,
            (
                room_id,
                qid,
                student_id,
                encode_answer(answer),
                nonce,
                submit_ts,
                seq,
                correct_value,
                score_value,
            ),
        )
        return rowcount > 0

    def count_submissions(self, room_id: str, qid: str) -> int:
        rows = self._run(
            "SELECT COUNT(*) FROM submissions WHERE room_id = ? AND qid = ?",
            (room_id, qid),
            fetch=True,
        )
        return int(rows[0][0])

    def get_submission(self, room_id: str, qid: str, student_id: str) -> dict | None:
        rows = self._run(
            "SELECT answer, submit_ts, seq FROM submissions "
            "WHERE room_id = ? AND qid = ? AND student_id = ?",
            (room_id, qid, student_id),
            fetch=True,
        )
        if not rows:
            return None
        answer, submit_ts, seq = rows[0]
        return {"answer": _decode_answer(answer), "submit_ts": submit_ts, "seq": seq}

    def list_submissions(self, room_id: str, qid: str) -> list[tuple[str, str | list[str]]]:
        """返回本题全部提交 [(student_id, answer)]，answer 已反序列化为原形态。"""
        rows = self._run(
            "SELECT student_id, answer FROM submissions WHERE room_id = ? AND qid = ?",
            (room_id, qid),
            fetch=True,
        )
        return [(row[0], _decode_answer(row[1])) for row in rows]

    def submission_details(self, room_id: str, qid: str) -> list[dict]:
        """本题全部提交 + 学生昵称（含判分标记），供老师端「谁选了这个答案」下钻。

        `answer` 已反序列化；`nickname` 缺失时为空串，由调用方回落学号。
        """
        rows = self._run(
            "SELECT s.student_id, COALESCE(st.nickname, ''), s.answer, s.is_correct, s.score "
            "FROM submissions s "
            "LEFT JOIN students st ON st.room_id = s.room_id AND st.student_id = s.student_id "
            "WHERE s.room_id = ? AND s.qid = ? ORDER BY s.seq",
            (room_id, qid),
            fetch=True,
        )
        return [
            {
                "student_id": row[0],
                "nickname": row[1],
                "answer": _decode_answer(row[2]),
                "is_correct": row[3],
                "score": row[4],
            }
            for row in rows
        ]

    def backfill_correct(self, room_id: str, qid: str, judgments: list[tuple[str, int]]) -> int:
        """单事务回填 is_correct；`judgments` 为 [(student_id, 0/1)]，返回受影响行数。"""
        if not judgments:
            return 0
        sql = (
            "UPDATE submissions SET is_correct = ? "
            "WHERE room_id = ? AND qid = ? AND student_id = ?"
        )
        params = [(int(flag), room_id, qid, student_id) for student_id, flag in judgments]
        return self._run_many(sql, params)

    def backfill_judgments(
        self, room_id: str, qid: str, judgments: list[tuple[str, int, float]]
    ) -> int:
        """单事务回填 `is_correct` 与部分得分；`judgments` 为 [(student_id, 0/1, score)]。"""
        if not judgments:
            return 0
        sql = (
            "UPDATE submissions SET is_correct = ?, score = ? "
            "WHERE room_id = ? AND qid = ? AND student_id = ?"
        )
        params = [
            (int(flag), max(0.0, min(1.0, float(score))), room_id, qid, student_id)
            for student_id, flag, score in judgments
        ]
        return self._run_many(sql, params)

    def correct_sum(self, room_id: str, qid: str) -> int:
        """DB 侧判对人数（`SUM(is_correct)`），用于与内存 `correct_count` 对账。"""
        rows = self._run(
            "SELECT COALESCE(SUM(is_correct), 0) FROM submissions WHERE room_id = ? AND qid = ?",
            (room_id, qid),
            fetch=True,
        )
        return int(rows[0][0])

    def replayed_nonces(self, room_id: str, qid: str, nonce: str) -> int:
        rows = self._run(
            "SELECT COUNT(*) FROM submissions WHERE room_id = ? AND qid = ? AND nonce = ?",
            (room_id, qid, nonce),
            fetch=True,
        )
        return int(rows[0][0])

    # ------------------------------------------------------------------ 状态写路径（W2）
    # 约束：这三个方法只在房间锁之外调用（由 server/main.py 负责），
    # 避免把状态落库塞进 submit_window 的持锁区，继续拉长提交路径。
    def save_room_state(
        self,
        room_id: str,
        title: str,
        state: str,
        *,
        owner_id: str = "",
        owner_name: str = "",
    ) -> None:
        """写入/更新房间状态；created_at 只在首次插入时落定，owner 一旦写入不再被覆盖。"""
        self._run(SQL_SAVE_ROOM, (room_id, title, state, _now_ts(), owner_id, owner_name))

    def save_question_state(
        self,
        room_id: str,
        qid: str,
        state: str,
        started_at: int | None,
        closed_at: int | None,
        *,
        stem: str = "",
        options: list[str] | None = None,
        correct: str = "",
        duration_s: int = 0,
    ) -> None:
        """写入/更新题目状态。

        首次插入需要完整题目信息（stem/options/correct/duration_s）；
        冲突更新只改写状态与时间戳，不会用缺省参数覆盖已有题目内容。
        """
        self._run(
            SQL_SAVE_QUESTION_STATE,
            self._question_state_params(
                room_id,
                qid,
                state,
                started_at,
                closed_at,
                stem=stem,
                options=options,
                correct=correct,
                duration_s=duration_s,
            ),
        )

    @staticmethod
    def _question_state_params(
        room_id: str,
        qid: str,
        state: str,
        started_at: int | None,
        closed_at: int | None,
        *,
        stem: str = "",
        options: list[str] | None = None,
        correct: str = "",
        duration_s: int = 0,
    ) -> tuple:
        return (
            room_id,
            qid,
            stem,
            json.dumps(list(options or []), ensure_ascii=False),
            correct,
            int(duration_s),
            state,
            started_at,
            closed_at,
        )

    @staticmethod
    def _custom_question_params(
        room_id: str,
        qid: str,
        qtype: str,
        stem: str,
        options: list[str],
        correct: str,
        accept: list[str],
        duration_s: int,
    ) -> tuple:
        return (
            room_id,
            qid,
            qtype,
            stem,
            json.dumps(list(options), ensure_ascii=False),
            correct,
            json.dumps(list(accept), ensure_ascii=False),
            int(duration_s),
            _now_ts(),
        )

    @staticmethod
    def _question_edit_params(
        room_id: str,
        qid: str,
        qtype: str,
        stem: str,
        options: list[str],
        correct: str,
        accept: list[str],
        duration_s: int,
    ) -> tuple:
        return (
            room_id,
            qid,
            qtype,
            stem,
            json.dumps(list(options), ensure_ascii=False),
            correct,
            json.dumps(list(accept), ensure_ascii=False),
            int(duration_s),
        )

    def save_question_bundle(
        self,
        room_id: str,
        qid: str,
        *,
        qtype: str,
        stem: str,
        options: list[str],
        correct: str,
        accept: list[str],
        duration_s: int,
        state: str = "DRAFT",
        started_at: int | None = None,
        closed_at: int | None = None,
        is_custom: bool = False,
    ) -> None:
        """S2：一次 Q_DEFINE 涉及的 question_edits / custom_questions / questions
        三条写入放进**同一事务**；任一条失败全部回滚，杜绝「回包失败但重启后部分生效」。

        `is_custom=True` 时额外写 custom_questions（新建自定义题的题面权威表）。
        """
        statements = [
            (SQL_SAVE_QUESTION_EDIT, self._question_edit_params(
                room_id, qid, qtype, stem, options, correct, accept, duration_s
            )),
        ]
        if is_custom:
            statements.append((SQL_SAVE_CUSTOM_QUESTION, self._custom_question_params(
                room_id, qid, qtype, stem, options, correct, accept, duration_s
            )))
        statements.append((SQL_SAVE_QUESTION_STATE, self._question_state_params(
            room_id,
            qid,
            state,
            started_at,
            closed_at,
            stem=stem,
            options=options,
            correct=correct,
            duration_s=duration_s,
        )))
        self._run_tx(statements)

    def save_custom_question(
        self,
        room_id: str,
        qid: str,
        qtype: str,
        stem: str,
        options: list[str],
        correct: str,
        accept: list[str],
        duration_s: int,
    ) -> None:
        """写入/更新教师上传的自定义题目（题面权威，状态仍由 questions 表维护）。"""
        self._run(
            SQL_SAVE_CUSTOM_QUESTION,
            self._custom_question_params(
                room_id, qid, qtype, stem, options, correct, accept, duration_s
            ),
        )

    def load_custom_questions(self, room_id: str) -> list[dict]:
        """读取当前房间自定义题目（按上传顺序）；options/accept 已反序列化。"""
        rows = self._run(
            "SELECT qid, qtype, stem, options_json, correct, accept_json, duration_s "
            "FROM custom_questions WHERE room_id = ? ORDER BY created_at, qid",
            (room_id,),
            fetch=True,
        )
        result: list[dict] = []
        for qid, qtype, stem, options_json, correct, accept_json, duration_s in rows:
            try:
                options = json.loads(options_json or "[]")
            except json.JSONDecodeError:
                options = []
            try:
                accept = json.loads(accept_json or "[]")
            except json.JSONDecodeError:
                accept = []
            result.append(
                {
                    "qid": qid,
                    "qtype": qtype,
                    "stem": stem,
                    "options": options if isinstance(options, list) else [],
                    "correct": correct,
                    "accept": accept if isinstance(accept, list) else [],
                    "duration_s": int(duration_s or 0),
                }
            )
        return result

    def save_question_edit(
        self,
        room_id: str,
        qid: str,
        qtype: str,
        stem: str,
        options: list[str],
        correct: str,
        accept: list[str],
        duration_s: int,
    ) -> None:
        """记录教师对题目的修改（内置题/自定义题通用）；deleted 置 0 以解除旧墓碑。"""
        self._run(
            SQL_SAVE_QUESTION_EDIT,
            self._question_edit_params(
                room_id, qid, qtype, stem, options, correct, accept, duration_s
            ),
        )

    def mark_question_deleted(self, room_id: str, qid: str) -> None:
        """写删除墓碑：重启后内置题不会从 config 复活，自定义题也不会被重新装载。"""
        sql = (
            "INSERT INTO question_edits (room_id, qid, deleted) VALUES (?, ?, 1) "
            "ON CONFLICT(room_id, qid) DO UPDATE SET deleted = 1"
        )
        self._run(sql, (room_id, qid))

    def load_question_edits(self, room_id: str) -> list[dict]:
        """读取本题房间的题目修改/删除记录（deleted=1 只关心 qid）。"""
        rows = self._run(
            "SELECT qid, deleted, qtype, stem, options_json, correct, accept_json, duration_s "
            "FROM question_edits WHERE room_id = ? ORDER BY qid",
            (room_id,),
            fetch=True,
        )
        result: list[dict] = []
        for qid, deleted, qtype, stem, options_json, correct, accept_json, duration_s in rows:
            try:
                options = json.loads(options_json or "[]")
            except json.JSONDecodeError:
                options = []
            try:
                accept = json.loads(accept_json or "[]")
            except json.JSONDecodeError:
                accept = []
            result.append(
                {
                    "qid": qid,
                    "deleted": bool(deleted),
                    "qtype": qtype,
                    "stem": stem,
                    "options": options if isinstance(options, list) else [],
                    "correct": correct,
                    "accept": accept if isinstance(accept, list) else [],
                    "duration_s": int(duration_s or 0),
                }
            )
        return result

    def touch_student(
        self,
        room_id: str,
        student_id: str,
        nickname: str,
        first_seen: int,
        last_seen: int,
    ) -> None:
        """写入/更新学生记录；冲突时保留首次出现的 first_seen。"""
        sql = (
            "INSERT INTO students (room_id, student_id, nickname, first_seen, last_seen) "
            "VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(room_id, student_id) DO UPDATE SET "
            "nickname = excluded.nickname, last_seen = excluded.last_seen"
        )
        self._run(sql, (room_id, student_id, nickname, first_seen, last_seen))

    # ------------------------------------------------------------------ 启动恢复读路径（W5）
    def load_room_state(self, room_id: str) -> dict | None:
        """读取房间行（`state` 只作参考，最终由 `RoomManager.recompute_state()` 重算）。"""
        rows = self._run(
            "SELECT room_id, title, state, created_at, owner_id, owner_name "
            "FROM rooms WHERE room_id = ?",
            (room_id,),
            fetch=True,
        )
        if not rows:
            return None
        room_id_, title, state, created_at, owner_id, owner_name = rows[0]
        return {
            "room_id": room_id_,
            "title": title,
            "state": state,
            "created_at": created_at,
            "owner_id": owner_id or "",
            "owner_name": owner_name or "",
        }

    def list_rooms(self) -> list[dict]:
        """列出全部房间行（含归档房间，由调用方按 `@archive-` 过滤）。"""
        rows = self._run(
            "SELECT room_id, title, state, created_at, owner_id, owner_name "
            "FROM rooms ORDER BY created_at, room_id",
            (),
            fetch=True,
        )
        return [
            {
                "room_id": room_id,
                "title": title,
                "state": state,
                "created_at": created_at,
                "owner_id": owner_id or "",
                "owner_name": owner_name or "",
            }
            for room_id, title, state, created_at, owner_id, owner_name in rows
        ]

    def load_questions(self, room_id: str) -> list[dict]:
        """读取房间内全部题目状态；`options` 已反序列化为 list。"""
        rows = self._run(
            "SELECT qid, stem, options_json, correct, duration_s, state, started_at, closed_at "
            "FROM questions WHERE room_id = ? ORDER BY qid",
            (room_id,),
            fetch=True,
        )
        result: list[dict] = []
        for qid, stem, options_json, correct, duration_s, state, started_at, closed_at in rows:
            try:
                options = json.loads(options_json or "[]")
            except json.JSONDecodeError:
                options = []
            result.append(
                {
                    "qid": qid,
                    "stem": stem,
                    "options": options if isinstance(options, list) else [],
                    "correct": correct,
                    "duration_s": int(duration_s or 0),
                    "state": state,
                    "started_at": started_at,
                    "closed_at": closed_at,
                }
            )
        return result

    def load_submissions(self, room_id: str, qid: str) -> list[dict]:
        """读取某题全部提交（answer 已反序列化，`is_correct` / `score` 可能为 None）。"""
        rows = self._run(
            "SELECT student_id, answer, submit_ts, seq, is_correct, score "
            "FROM submissions WHERE room_id = ? AND qid = ? ORDER BY seq",
            (room_id, qid),
            fetch=True,
        )
        return [
            {
                "student_id": student_id,
                "answer": _decode_answer(answer),
                "submit_ts": submit_ts,
                "seq": seq,
                "is_correct": is_correct,
                "score": score,
            }
            for student_id, answer, submit_ts, seq, is_correct, score in rows
        ]

    def max_seq(self) -> int:
        """全库最大提交序号；空库返回 0，供 `itertools.count(max_seq + 1)` 续号。"""
        rows = self._run("SELECT COALESCE(MAX(seq), 0) FROM submissions", (), fetch=True)
        return int(rows[0][0])

    def null_correct_count(self, room_id: str) -> int:
        """`is_correct IS NULL` 的历史行数（启动日志 NULL_CORRECT=n，不在启动期重判）。"""
        rows = self._run(
            "SELECT COUNT(*) FROM submissions WHERE room_id = ? AND is_correct IS NULL",
            (room_id,),
            fetch=True,
        )
        return int(rows[0][0])

    def mark_room_deleted(self, room_id: str) -> None:
        """记下「这个房间被教师删除了」：内置房间重启时不再按 config 重建。"""
        self._run(
            "INSERT INTO room_tombstones (room_id, deleted_at) VALUES (?, ?) "
            "ON CONFLICT(room_id) DO UPDATE SET deleted_at = excluded.deleted_at",
            (room_id, _now_ts()),
        )

    def clear_room_deleted(self, room_id: str) -> None:
        """同号房间被重新创建：撤销墓碑（否则下次重启又会把它当成已删除）。"""
        self._run("DELETE FROM room_tombstones WHERE room_id = ?", (room_id,))

    def room_is_deleted(self, room_id: str) -> bool:
        rows = self._run(
            "SELECT 1 FROM room_tombstones WHERE room_id = ?", (room_id,), fetch=True
        )
        return bool(rows)

    def list_deleted_rooms(self) -> set[str]:
        """启动期一次性读全部墓碑，避免逐个房间查库。"""
        rows = self._run("SELECT room_id FROM room_tombstones", (), fetch=True)
        return {str(row[0]) for row in rows or []}

    def archive_room(self, room_id: str, archive_room_id: str) -> int:
        """把当前房间的全部数据整体改名到归档房间号（单事务）。

        「关闭房间」（ROOM_CLOSE）用它保留整轮提交/统计/审计；
        归档房间不再参与在线恢复，但可以用导出脚本按 archive_room_id 复盘。
        `custom_questions` 是教师上传的题面而非作答数据，不参与归档（题目继续保留）。
        """
        # v1.23：chat_messages 必须一起归档，否则删房后会留下 room_id 已不存在的孤儿聊天记录。
        tables = ("rooms", "questions", "submissions", "students", "events", "chat_messages")
        statements = [
            (f"UPDATE {table} SET room_id = ? WHERE room_id = ?", (archive_room_id, room_id))
            for table in tables
        ]
        # 归档房间只读，禁言状态随房间生命周期结束，不跟随归档。
        statements.append(("DELETE FROM chat_mutes WHERE room_id = ?", (room_id,)))
        statements.append(("DELETE FROM room_chat_settings WHERE room_id = ?", (room_id,)))
        return self._run_tx(statements)

    # ------------------------------------------------------------------ 聊天（v1.23）
    def append_chat(
        self,
        *,
        room_id: str,
        seq: int,
        scope: str,
        thread_id: str,
        sender_id: str,
        sender_name: str,
        sender_role: str,
        to: str,
        text: str,
        mentions: list[str],
        anonymous: bool,
        ts: int,
    ) -> None:
        """fire-and-forget 写聊天记录：聊天绝不能阻塞答题线程（与 `log_event` 同口径）。

        代价是极端情况下（进程被杀）可能丢最后若干条；聊天不承担业务一致性，
        因此不占用 `_run` 的同步等待。
        """
        if self._closed or not self._writer_alive:
            log.warning("db-writer 不可用，聊天记录丢弃 room=%s seq=%s", room_id, seq)
            return
        try:
            self._queue.put(
                (
                    "INSERT INTO chat_messages "
                    "(room_id, seq, scope, thread_id, sender_id, sender_name, sender_role, "
                    "to_id, text, mentions, anonymous, ts) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        room_id,
                        int(seq),
                        scope,
                        thread_id,
                        sender_id,
                        sender_name,
                        sender_role,
                        to or "",
                        text,
                        ",".join(mentions or []),
                        1 if anonymous else 0,
                        int(ts),
                    ),
                    False,
                    None,
                    None,
                    False,
                )
            )
        except Exception:
            log.warning("聊天记录入队失败 room=%s seq=%s", room_id, seq, exc_info=True)

    def delete_chat(self, room_id: str, seq: int) -> None:
        """回滚一条「已落库但没送达」的聊天记录。

        与 `append_chat` 走同一条 fire-and-forget 队列：单写线程 FIFO 保证 DELETE 排在
        对应 INSERT 之后，不会出现「先删后插」的残留行。用途见
        `ClassLiveServer._on_chat_send` 的学生私聊兜底分支——回 1015（未送达）的消息
        不应留在库里，否则「未送达 = 不落库」的协议承诺就不成立。
        """
        if self._closed or not self._writer_alive:
            log.warning("db-writer 不可用，无法回滚聊天记录 room=%s seq=%s", room_id, seq)
            return
        try:
            self._queue.put(
                (
                    "DELETE FROM chat_messages WHERE room_id = ? AND seq = ?",
                    (room_id, int(seq)),
                    False,
                    None,
                    None,
                    False,
                )
            )
        except Exception:
            log.warning("聊天记录回滚入队失败 room=%s seq=%s", room_id, seq, exc_info=True)

    def load_chat_state(self, room_id: str) -> dict:
        """启动恢复：房间内最大序号 + 禁言状态（全员/单人）。"""
        seq_rows = self._run(
            "SELECT COALESCE(MAX(seq), 0) FROM chat_messages WHERE room_id = ?",
            (room_id,),
            fetch=True,
        )
        seq = int(seq_rows[0][0] or 0) if seq_rows else 0
        setting_rows = self._run(
            "SELECT mute_all FROM room_chat_settings WHERE room_id = ?",
            (room_id,),
            fetch=True,
        )
        mute_all = bool(setting_rows[0][0]) if setting_rows else False
        mute_rows = self._run(
            "SELECT student_id FROM chat_mutes WHERE room_id = ?",
            (room_id,),
            fetch=True,
        )
        return {
            "seq": seq,
            "mute_all": mute_all,
            "muted_ids": [str(row[0]) for row in mute_rows or []],
        }

    def load_chat_recent(self, room_id: str, limit: int = 200) -> list[dict]:
        """启动恢复：按 seq 升序返回最近 N 条（用于回填内存环形缓冲）。"""
        limit = max(1, min(int(limit), 500))
        rows = self._run(
            "SELECT seq, scope, thread_id, sender_id, sender_name, sender_role, "
            "to_id, text, mentions, anonymous, ts "
            "FROM chat_messages WHERE room_id = ? ORDER BY seq DESC LIMIT ?",
            (room_id, limit),
            fetch=True,
        )
        items: list[dict] = []
        for (
            seq,
            scope,
            thread_id,
            sender_id,
            sender_name,
            sender_role,
            to_id,
            text,
            mentions,
            anonymous,
            ts,
        ) in reversed(rows or []):
            items.append(
                {
                    "room_id": room_id,
                    "seq": int(seq),
                    "scope": str(scope),
                    "thread_id": str(thread_id),
                    "sender_id": str(sender_id),
                    "sender_name": str(sender_name or ""),
                    "sender_role": str(sender_role),
                    "to": str(to_id or ""),
                    "text": str(text),
                    "mentions": [part for part in str(mentions or "").split(",") if part],
                    "anonymous": bool(anonymous),
                    "ts": int(ts),
                }
            )
        return items

    def save_chat_mute(self, room_id: str, mute_all: bool, muted_ids: set[str]) -> None:
        """整表覆盖该房间的禁言状态（单事务、异步）：避免逐条增删导致重启后状态错乱。"""
        statements = [
            ("DELETE FROM chat_mutes WHERE room_id = ?", (room_id,)),
            (
                "INSERT INTO room_chat_settings (room_id, mute_all) VALUES (?, ?) "
                "ON CONFLICT(room_id) DO UPDATE SET mute_all = excluded.mute_all",
                (room_id, 1 if mute_all else 0),
            ),
        ]
        for student_id in sorted(muted_ids):
            statements.append(
                ("INSERT INTO chat_mutes (room_id, student_id) VALUES (?, ?)", (room_id, student_id))
            )
        if self._closed or not self._writer_alive:
            log.warning("db-writer 不可用，禁言状态未落库 room=%s", room_id)
            return
        try:
            self._queue.put((statements, (), False, None, None, "tx"))
        except Exception:
            log.warning("禁言状态入队失败 room=%s", room_id, exc_info=True)

    # ------------------------------------------------------------------ 审计事件（W5）
    def log_event(
        self,
        room_id: str,
        kind: str,
        *,
        qid: str = "",
        student_id: str = "",
        detail: dict | None = None,
    ) -> None:
        """fire-and-forget 写 `events`：不经 `_run`，不等待、不抛出。

        红线（W5 方案 §2.4.3）：绝不能在房间锁内调用；审计失败只告警，不影响业务。
        """
        if self._closed:
            self._dropped_events += 1
            log.warning("Store 已关闭，审计事件丢弃 kind=%s 累计=%d", kind, self._dropped_events)
            return
        if not self._writer_alive:
            self._dropped_events += 1
            log.error(
                "db-writer 不可用，审计事件丢弃 kind=%s student_id=%s 累计=%d",
                kind,
                student_id,
                self._dropped_events,
            )
            return
        try:
            self._queue.put(
                (
                    "INSERT INTO events (room_id, qid, student_id, kind, ts, detail) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        room_id,
                        qid,
                        student_id,
                        kind,
                        _now_ts(),
                        json.dumps(detail or {}, ensure_ascii=False, separators=(",", ":")),
                    ),
                    False,
                    None,
                    None,
                    False,
                )
            )
        except Exception:
            log.warning("审计事件入队失败 kind=%s", kind, exc_info=True)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._queue.put(None)
        self._thread.join(timeout=5.0)
        if self._thread.is_alive():
            log.error(
                "db-writer 未在 5s 内退出，仍有 %d 条写任务未落库",
                self._queue.unfinished_tasks,
            )
        elif self._queue.unfinished_tasks:
            log.error(
                "db-writer 已退出但仍有 %d 条写任务未落库，审计链可能不完整",
                self._queue.unfinished_tasks,
            )
        if self._dropped_events:
            log.warning("本次运行共丢弃审计事件 %d 条", self._dropped_events)
