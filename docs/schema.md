# ClassLive 数据库说明（SQLite）

> 维护人：成员 B（业务与数据层）
> 代码实现：`server/store.py`
> 适用版本：W5 表结构 **v1.4**；**v1.5（v1.14 协议）** 在 `submissions` 增加可空 `score REAL`（多选部分给分），迁移幂等，旧库无需重建。

---

## 1. 设计目标与边界

| 目标 | 落实方式 |
|------|----------|
| 提交记录可追溯 | 每次首次提交写入 `submissions` 一行 |
| 重复提交不重复计票 | `UNIQUE(room_id, qid, student_id)` + `INSERT OR IGNORE` |
| 不因并发写产生 `database is locked` | 全进程仅 **1 个 DB 写线程**，独占连接、串行执行 |
| 统计实时 | 计数以内存 `StatsAggregator` 为准，DB 不参与实时统计 |

**明确不做**：历史数据清理、多教室分库、`events` 的自动归档。重启恢复已在 W5 落地（§6.2 / §6.5），审计事件表 W5 建表（§3.5）。

---

## 2. 文件与连接参数

| 项 | 值 |
|----|----|
| 数据库路径 | `config.json` → `storage.path`，默认 `data/classlive.db` |
| 路径解析 | 相对路径按项目根目录（`classlive/`）解析 |
| 日志模式 | `PRAGMA journal_mode=WAL`（产生 `-wal` / `-shm` 旁文件） |
| 同步级别 | `PRAGMA synchronous=NORMAL` |
| 锁等待 | `timeout=5.0` |
| 事务模式 | `isolation_level=None`，写语句后显式 `commit()` |

> WAL 允许「1 写多读」。本项目只有写线程访问连接，因此不存在多写者竞争。

---

## 3. 表结构

建表 SQL 常量：`server/store.py` 中的 `SCHEMA_SQL`，启动时由 DB 写线程执行 `executescript`（全部 `CREATE ... IF NOT EXISTS`，可重复执行）。

### 3.1 rooms

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `room_id` | TEXT | PRIMARY KEY | 房间标识 |
| `title` | TEXT | NOT NULL | 房间标题 |
| `state` | TEXT | NOT NULL | `IDLE` / `ACTIVE` / `CLOSED` |
| `created_at` | INTEGER | NOT NULL | 创建时间，UTC 毫秒 |
| `owner_id` | TEXT | NOT NULL DEFAULT `''` | **v1.18** 创建者学号；空串表示内置房间（v1.19 起同样可被教师删除） |
| `owner_name` | TEXT | NOT NULL DEFAULT `''` | **v1.18** 创建者显示名 |

> 第 2 周（W2）起该表在运行期写入：发题时 UPSERT 为 `ACTIVE`，收卷后 UPSERT 为 `IDLE` / `CLOSED`
> （`created_at` 只在首次插入时落定，后续更新不覆盖）。写调用点在房间锁之外，见 §6.1。

### 3.1.1 room_tombstones（v1.19）

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `room_id` | TEXT | PRIMARY KEY | 已删除的房间标识 |
| `deleted_at` | INTEGER | NOT NULL | 删除时间，UTC 毫秒 |

> 房间被 `ROOM_CLOSE` 删除时写入。启动时 `_room_specs()` 会跳过墓碑中的 room_id，
> 避免 `config.room` / `config.rooms[]` 里的内置房间删掉后又被重建；
> 同号房间重新 `ROOM_CREATE` 时删除对应墓碑。

### 3.2 questions

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `room_id` | TEXT | PK 组成 | 房间标识 |
| `qid` | TEXT | PK 组成 | 题号，如 `Q1` |
| `stem` | TEXT | NOT NULL | 题干 |
| `options_json` | TEXT | NOT NULL | 选项数组的 JSON 字符串 |
| `correct` | TEXT | NOT NULL | 正确答案：单选 `A`~`D`；多选 `"A,C"`；填空 `accept[0]` |
| `duration_s` | INTEGER | NOT NULL | 答题时长（秒） |
| `state` | TEXT | NOT NULL | `DRAFT` / `LIVE` / `CLOSED` |
| `started_at` | INTEGER | 可空 | 发题时间（UTC 毫秒） |
| `closed_at` | INTEGER | 可空 | 收卷时间（UTC 毫秒） |

主键：`PRIMARY KEY (room_id, qid)`。

> 第 2 周（W2）起运行期写入：发题 UPSERT 为 `LIVE` 并记录 `started_at`；收卷（手工或定时）UPSERT 为 `CLOSED` 并记录 `closed_at`。
> 首次插入时写入完整题目信息（`stem/options_json/correct/duration_s`），冲突更新只改 `state/started_at/closed_at`，不用缺省参数覆盖题目内容。

### 3.3 submissions（核心表）

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `room_id` | TEXT | NOT NULL，UNIQUE 组成 | 房间标识 |
| `qid` | TEXT | NOT NULL，UNIQUE 组成 | 题号 |
| `student_id` | TEXT | NOT NULL，UNIQUE 组成 | 学号 |
| `answer` | TEXT | NOT NULL | 提交的答案：单选/填空为原文，多选为紧凑 JSON `["A","C"]`（见 §6.4） |
| `nonce` | TEXT | NOT NULL | 客户端生成的随机串，**仅用于日志追溯，不是幂等键**（幂等由唯一索引裁决，见 §5、§6.3） |
| `submit_ts` | INTEGER | NOT NULL | 服务端接收时间（UTC 毫秒） |
| `seq` | INTEGER | NOT NULL | 服务端全局递增序号 |
| `is_correct` | INTEGER | 可空 | `1` 判对 / `0` 判错 / `NULL` 未判分；收卷时批量回填（见 §6.4） |
| `score` | REAL | 可空 | **v1.5** 部分得分 0~1：多选按「命中−错选」比例计算，单选/填空为 0/1；提交与收卷回填两处写入 |

**唯一索引**：`UNIQUE (room_id, qid, student_id)` —— 幂等的数据库级兜底。

**普通索引**：`idx_submissions_qid ON submissions (room_id, qid)` —— 按题统计与按题查重。

### 3.4 students

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `room_id` | TEXT | PK 组成 | 房间标识 |
| `student_id` | TEXT | PK 组成 | 学号 |
| `nickname` | TEXT | NOT NULL | 显示名 |
| `first_seen` | INTEGER | NOT NULL | 首次加入时间 |
| `last_seen` | INTEGER | NOT NULL | 最近一次活动时间 |

主键：`PRIMARY KEY (room_id, student_id)`。

> 第 2 周（W2）起运行期写入：每次 `JOIN`（含重连认领）UPSERT 一行；`first_seen` 保留首次值，`last_seen` 刷新为当次 `JOIN` 的时间。
> 在线状态仍以 `SessionRegistry` 为实时权威，`students` 表只作持久化记录。

### 3.5 events（W5 新增，审计）

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `id` | INTEGER | PRIMARY KEY AUTOINCREMENT | 单调递增，事件先后顺序的权威 |
| `room_id` | TEXT | NOT NULL | 房间标识 |
| `qid` | TEXT | NOT NULL DEFAULT `''` | 与题目相关时填写（`join` 为空） |
| `student_id` | TEXT | NOT NULL DEFAULT `''` | 与单个学生相关时填写（`q_start`/`q_close` 为空） |
| `kind` | TEXT | NOT NULL | `join` / `q_start` / `submit` / `submit_dup` / `q_close` |
| `ts` | INTEGER | NOT NULL | 服务端接收时间（UTC 毫秒） |
| `detail` | TEXT | NOT NULL DEFAULT `'{}'` | 紧凑 JSON 对象，字段随 `kind` 变化（见 §6.5） |

索引：`idx_events_room_ts ON events (room_id, ts)`、`idx_events_qid_kind ON events (room_id, qid, kind)`。

> **只写不读**：`events` 是**审计/归因**用途，不参与实时统计，也不参与重启恢复（恢复只读 `rooms/questions/submissions`）。

### 3.6 chat_messages（v1.23 新增）

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `id` | INTEGER | PRIMARY KEY AUTOINCREMENT | 物理写入顺序 |
| `room_id` | TEXT | NOT NULL | 房间标识；`ROOM_CLOSE` 时随表归档为 `<room_id>@archive-*` |
| `seq` | INTEGER | NOT NULL | **房间内**聊天序号，由 `ChatManager` 在内存分配；重启后从 `MAX(seq)` 续接 |
| `scope` | TEXT | NOT NULL | `room`（课堂频道）/ `private`（师生一对一） |
| `thread_id` | TEXT | NOT NULL | `room` 或 `dm:<student_id>`；**不含 room_id**，归档只需更新 `room_id` 列 |
| `sender_id` | TEXT | NOT NULL | 发送者学号（服务端从会话取，忽略客户端传值） |
| `sender_name` | TEXT | NOT NULL | 发送时显示名 |
| `sender_role` | TEXT | NOT NULL | `student` / `teacher` |
| `to_id` | TEXT | NOT NULL DEFAULT `''` | 私聊目标学号；频道消息为空串 |
| `text` | TEXT | NOT NULL | 正文，≤ `chat.max_chars` |
| `mentions` | TEXT | NOT NULL DEFAULT `''` | 逗号分隔学号，可含 `@all`（已由服务端过滤为本房间成员） |
| `anonymous` | INTEGER | NOT NULL DEFAULT 0 | 匿名频道消息：对同学隐藏身份，教师端仍可追溯 |
| `ts` | INTEGER | NOT NULL | 服务端 UTC 毫秒时间戳 |

索引：`idx_chat_room_seq ON chat_messages (room_id, seq)`、`idx_chat_thread ON chat_messages (room_id, thread_id, seq)`。

> **写路径与业务表不同**：聊天记录走 fire-and-forget（与 `events` 同口径），不占用 `_run` 的同步等待，
> 避免一次聊天把同房间的答题提交一起卡住；极端断电情况下可能丢最后若干条，聊天不承担业务一致性。

### 3.7 room_chat_settings（v1.23 新增）

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `room_id` | TEXT | PRIMARY KEY | 房间标识 |
| `mute_all` | INTEGER | NOT NULL DEFAULT 0 | 全员禁言开关；`ROOM_CLOSE` 归档时删除 |

### 3.8 chat_mutes（v1.23 新增）

| 字段 | 类型 | 约束 | 说明 |
|------|------|------|------|
| `room_id` | TEXT | NOT NULL | 房间标识 |
| `student_id` | TEXT | NOT NULL | 被单人禁言的学生学号 |

主键：`(room_id, student_id)`；`save_chat_mute` 采用「先删后插」整表覆盖，避免逐条增删导致重启后状态错乱。

---

## 4. 写线程模型

```text
连接线程 / 消息处理线程
        │  (sql, params) + Event
        ▼
   queue.Queue
        │
        ▼
  db-writer 单线程  ── 独占 sqlite3.Connection ──→ classlive.db
        │
        └── 写结果写入 box，Event.set() 唤醒调用方
```

- 线程名：`db-writer`，daemon。
- 初始化：线程创建后先建连接、设 PRAGMA、执行建表；`_ready` 事件保证 `Store.__init__` 返回时表已存在。
- 每个写任务携带 `threading.Event` 与结果字典；`insert_submission` 同步等待（上限 5 s），保证「写库成功」先于「回 ACK」。
- 关闭：向队列投递 `None` 哨兵，join 线程，关闭连接。

---

## 5. 幂等写入语义

```sql
INSERT OR IGNORE INTO submissions
  (room_id, qid, student_id, answer, nonce, submit_ts, seq)
VALUES (?, ?, ?, ?, ?, ?, ?);
```

| 返回值 | 判定 | 服务端动作 |
|--------|------|-----------|
| `rowcount > 0` → `True` | 首次写入 | 更新内存计数 → 回 `SUBMIT_ACK` → 广播 `STATS` |
| `rowcount == 0` → `False` | 命中唯一索引，重复 | 查 `first_submit_ts` → 回 `SUBMIT_DUP`，**不更新计数** |

**顺序原则**：数据库先裁决，内存后计数。即使 `StatsAggregator` 的集合判断失效，唯一索引仍能兜住；反之不成立，所以 DB 在前。

---

## 6. 内存与数据库的一致性

| 数据 | 权威来源 | 落库时机 |
|------|----------|----------|
| 各选项票数 / 已提交人数 | 内存 `StatsAggregator` | 每次有效提交写 1 行 `submissions`，票数可由该题行数重算 |
| 在线人数 | `SessionRegistry` | 不落库（`students.last_seen` 仅供展示/追溯） |
| 房间/题目状态 | `RoomManager` | W2 起在 `JOIN` / 发题 / 收卷三个时点 UPSERT（见 §6.1） |

**口径声明**：`stats` 仍是**实时权威**；DB 只作**持久化 + 幂等兜底**。任何展示类数字（`STATS.submitted/counts`）都必须读内存，不得改成读 DB。

对账方式：`SELECT COUNT(*) FROM submissions WHERE room_id=? AND qid=?` 应等于 `STATS.submitted` 等于 `Q_CLOSED.final_counts` 之和（`test_dedup.py`、`test_state_machine.py` 覆盖）。

### 6.1 W2 状态写路径（新增）

| 方法 | 触发时点 | SQL 语义 |
|------|----------|----------|
| `touch_student(room_id, student_id, nickname, first_seen, last_seen)` | `main.py::_on_join`（首次加入与重连都调用） | `INSERT ... ON CONFLICT DO UPDATE`：更新 `nickname`/`last_seen`，`first_seen` 保留 |
| `save_room_state(room_id, title, state)` | `_on_q_start`（`ACTIVE`）、`_finish_question`（`IDLE`/`CLOSED`） | 同上，`created_at` 仅首次写入 |
| `save_question_state(room_id, qid, state, started_at, closed_at, ...)` | `_on_q_start`（`LIVE`）、`_finish_question`（`CLOSED`，手工与定时同路径） | 冲突时只更新 `state`/`started_at`/`closed_at` |

**硬约束：三个方法都在房间锁之外调用。** `_on_submit` 已在 `RoomManager.submit_window()` 锁内完成「判定 + 落库」；状态写若也进锁会继续拉长提交路径。写失败只 `log.warning`，不回滚业务状态——DB 是兜底不是权威。

**W2 阶段边界（历史）**：W2 只写不读；读取与恢复在 W5 落地，见 §6.2。

### 6.2 重启恢复读路径（W5 已落地，v1.4）

`server/main.py::ClassLiveServer._recover()` 在 `Store` 建表/迁移完成后调用以下只读方法（全部走单写线程的 `fetch` 通道，不新增线程）：

```sql
-- load_room_state()：仅作参考，房间状态最终由 recompute_state() 重算
SELECT room_id, title, state, created_at FROM rooms WHERE room_id = ?;

-- load_questions()
SELECT qid, stem, options_json, correct, duration_s, state, started_at, closed_at
FROM questions WHERE room_id = ? ORDER BY qid;

-- load_submissions()
SELECT student_id, answer, submit_ts, seq, is_correct, score
FROM submissions WHERE room_id = ? AND qid = ? ORDER BY seq;

-- max_seq()
SELECT COALESCE(MAX(seq), 0) FROM submissions;

-- null_correct_count()：只进启动日志 NULL_CORRECT=n，不在启动期重判
SELECT COUNT(*) FROM submissions WHERE room_id = ? AND is_correct IS NULL;
```

恢复要点：

1. **权威划分**：`config.json` 是内容权威（题干/选项/正确答案/`qtype`/`accept`/时长），DB 是状态权威（`state`/`started_at`/`closed_at`/提交行）。`questions` 表没有 `qtype/accept` 列，禁止从 DB 反推题型。
2. `state='LIVE'` 且 `deadline_ts > now` → 恢复 LIVE 并重挂 timer；已过期 → 置 `CLOSED` 并走 `_finish_question(reason="restart_expired")` 正常回填 + 广播，避免启动瞬间给客户端一个"永远 LIVE 但已过期"的题。
3. 每题 `load_submissions` → `StatsAggregator.restore(qid, rows)`，恢复 `counts/freq/correct` 的内存权威。
4. `_last_qid` = `started_at` 最大的题（重连补发 `Q_STARTED` 用）；`_seq = itertools.count(max_seq() + 1)`。
5. DB 有、`config` 无的历史孤儿题**不实例化**，日志 `RESTORE_ORPHAN`，数据保留供 CSV 导出。
6. 不恢复学生 TCP 会话 / registry / `pending.json`（客户端本地状态）。

### 6.3 补交与幂等（W3 新增）

**补交（断线重交）不新增任何表、不改任何列**：它复用同一条 `INSERT OR IGNORE ... ON UNIQUE (room_id, qid, student_id)`。

| 场景 | DB 行为 | 返回给客户端 |
|------|---------|--------------|
| 首次提交 / 补交且此前从未落库 | `rowcount=1` 新增 1 行 | `SUBMIT_ACK` |
| 补交但此前已落库（ACK 丢失后重连） | `rowcount=0` 命中唯一索引，**不新增行** | `SUBMIT_DUP`（带 `first_submit_ts`） |
| 收卷后补交 | 在 `submit_window` 锁内先判 `CLOSED` → 不进入 SQL | `ERROR 1004` |
| 超截止补交 | 锁内判 `deadline_ts` → 不进入 SQL | `ERROR 1005` |

**`nonce` 不是幂等键**：补交复用同一 `nonce` 是合法的，服务端不会因此判重；判重只看唯一索引。反过来，若客户端修好了一个错误答案再用新 `nonce` 重发，仍会被唯一索引拦住并回 `SUBMIT_DUP`（先到先得）。

**客户端补交缓存不落库**：`data/sim/<student_id>/pending.json`、`data/student/<student_id>/pending.json` 属客户端本地状态（协议 R9），服务端永不读写；`data/` 已在 `.gitignore` 中忽略。

**对账 SQL（每次 M3 复现后执行）**：

```sql
-- 1) 本题行数（应 = STATS.submitted = Σfinal_counts）
SELECT COUNT(*) FROM submissions WHERE room_id = ? AND qid = ?;
-- 2) 重复行必须为空（补交命中唯一索引，不得产生第二行）
SELECT room_id, qid, student_id, COUNT(*) AS c
FROM submissions GROUP BY room_id, qid, student_id HAVING c > 1;
-- 3) 本题的答案分布（与 Q_CLOSED.final_counts 对照）
SELECT answer, COUNT(*) FROM submissions WHERE room_id = ? AND qid = ? GROUP BY answer;
```

**隔离文件的回收路径**（避免 `data/` 无限增长）：

- 产生：`PendingStore.load()` 读到半截 JSON / 版本不符 / `student_id` 不一致时，把原文件改名为 `pending.bad-<ts>.json`（同目录），并返回 `None`（不抛异常，日志 `PENDING_QUARANTINE`）。
- 回收：`pending.bad-*.json` 只用于事后归因；验收完成或每次演示前，直接删除 `data/sim/<sid>/pending.bad-*.json`、`data/student/<sid>/pending.bad-*.json` 即可（无程序引用、不参与补交）。
- 正式运行中不会主动累积：同一目录内每 60s 最多产生一个隔离文件，且这些文件均不会被再次读取。

### 6.4 W4 多题型列与回填（v1.3 新增，v1.5 扩展部分给分）

**不新增表**；`submissions` 在 v1.3 增加 `is_correct`，v1.5 再增加 `score REAL`；`questions.correct` 的口径扩到多选/填空（仍是单个 TEXT）。

| 项 | 规则 |
|----|------|
| `answer` 序列化 | 唯一入口 `store.encode_answer()`：`multi` → 排序去重后紧凑 JSON `["A","C"]`；`single`/`fill` → 原文（`fill` 已 `strip`、≤40 字） |
| `answer` 反序列化 | `store._decode_answer()`：仅当以 `[` 开头且能解析为 `list` 时回 `list`，否则原样返回——**旧库纯字符串数据无需迁移** |
| 迁移 | `Store._migrate()` 在写线程建表后执行 `PRAGMA table_info(submissions)`，缺 `is_correct` → 补列，缺 `score` → `ALTER TABLE submissions ADD COLUMN score REAL`；重复启动幂等，新库由建表 SQL 直接带列 |
| 写入 | `insert_submission(..., is_correct=..., score=...)`：提交路径即写入判分结果；`score` 为 0~1，`is_correct` 只在完全正确时为 1 |
| 回填 | 收卷 `backfill_judgments(room_id, qid, [(student_id, 0/1, score), ...])` 在**单事务**内批量 `UPDATE` 两列，调用点 `server/main.py::_finish_question`；`backfill_correct` 保留给旧测试/只判对场景 |
| 读回 | `load_submissions(room_id, qid)` 返回含 `is_correct` / `score` 的字典，`answer` 已反序列化，供重启恢复与 CSV 导出 |

**对账 SQL（判对人数）**：

```sql
-- 应与 STATS.correct_count（内存口径）相等
SELECT COALESCE(SUM(is_correct), 0) FROM submissions WHERE room_id = ? AND qid = ?;
-- 多选答案：确认序列化为 JSON 数组（每行应为 ["A","C"] 形态，不含空格）
SELECT student_id, answer, is_correct FROM submissions WHERE room_id = ? AND qid = ?;
```

> 口径不变：`is_correct` 只作持久化与事后对账，实时展示（`STATS.correct_count`）仍读内存 `StatsAggregator`。

### 6.5 审计事件 events（W5 新增，v1.4）

**写入模型（fire-and-forget）**：`Store.log_event()` 直接把 SQL 任务放进 `db-writer` 队列，携带 `event=None, box=None`——`_writer_loop` 只执行 `INSERT` 并 `commit`，**不等待、不向调用方抛错**；异常仅 `log.warning`。因此审计写入绝不会拖慢或打断 `SUBMIT_ACK`。

**红线**：`log_event` 不得在房间锁内调用（与 §6.1 同一条约束），全部写在 `server/main.py` 锁外。

| `kind` | 写入点 | `qid` | `student_id` | `detail` 字段 |
|--------|--------|-------|--------------|---------------|
| `join` | `_on_join`（WELCOME 之后） | `''` | 学号 | `role` / `nickname` / `session_id` |
| `q_start` | `_on_q_start`（落库之后、广播之前） | 题号 | `''` | `qtype` / `deadline_ts` / `students` |
| `submit` | `_on_submit` 成功分支（锁外） | 题号 | 学号 | `seq` / `is_correct` / `shape`（`str` 或 `list`） |
| `submit_dup` | `_on_submit` 命中唯一索引（锁外） | 题号 | 学号 | `first_submit_ts` |
| `q_close` | `_finish_question`（广播 `STATS` 之前，手工/定时/重启过期同路径） | 题号 | `''` | `reason` / `submitted` / `correct_count` |

> `q_close` 的 `is_correct` 回填先于审计写入（同一路径内顺序固定），因此审计里的 `correct_count` 与 DB `SUM(is_correct)` 同口径。

**对账 SQL**：

```sql
-- 1) 本次课堂的事件流水（按 id 看真实先后）
SELECT id, ts, kind, qid, student_id, detail FROM events
WHERE room_id = ? ORDER BY id;

-- 2) 提交类事件与 submissions 行数对账：submit 应 = 行数，submit_dup 应 = 重复尝试数
SELECT kind, COUNT(*) FROM events WHERE room_id = ? AND qid = ?
GROUP BY kind;

-- 3) 收卷事件里的 correct_count 与 DB 判对人数对账
SELECT COALESCE(SUM(is_correct), 0) FROM submissions WHERE room_id = ? AND qid = ?;
```

**失败隔离验证**：`tests/test_events.py::test_audit_failure_does_not_break_ack` 在 `DROP TABLE events` 后仍要求 `SUBMIT_ACK` 正常、`submissions` 行数不变。

---

## 7. 常用查询

```sql
-- 某题总提交数
SELECT COUNT(*) FROM submissions WHERE room_id = 'demo-room' AND qid = 'Q1';

-- 某题各选项分布
SELECT answer, COUNT(*) FROM submissions
WHERE room_id = 'demo-room' AND qid = 'Q1' GROUP BY answer;

-- 某学生是否已提交
SELECT answer, submit_ts, seq FROM submissions
WHERE room_id = 'demo-room' AND qid = 'Q1' AND student_id = 'S001';

-- 检查是否有重复（应恒为 0 行）
SELECT room_id, qid, student_id, COUNT(*) c FROM submissions
GROUP BY room_id, qid, student_id HAVING c > 1;

-- 本次课堂事件流水（审计归因，按 id 看真实先后）
SELECT id, ts, kind, qid, student_id, detail FROM events
WHERE room_id = 'demo-room' ORDER BY id;
```

---

## 8. 验证与重置

| 场景 | 操作 |
|------|------|
| 单元测试 | `python -m unittest discover -s tests -v`（`test_dedup.py` 覆盖重复插入与并发计数） |
| 清空演示数据 | 停止服务端后删除 `data/classlive.db`、`classlive.db-wal`、`classlive.db-shm` |
| 确认表存在 | `sqlite3 data/classlive.db ".tables"` 应输出 `events questions rooms students submissions` |

---

## 9. 变更记录

| 版本 | 时间 | 变更 |
|------|------|------|
| v1 | 第 1 周（W1） | 建立 4 张表、`UNIQUE(room_id,qid,student_id)`、单写线程；不含 `events` 表与重启恢复 |
| v1.1 | 第 2 周（W2） | `rooms/questions/students` 从「仅建表」变为运行期写入：新增 `save_room_state` / `save_question_state` / `touch_student`（锁外调用，§6.1）；补恢复查询占位（§6.2）；**恢复逻辑与 `events` 表仍不做** |
| v1.2 | 第 3 周（W3） | 新增 §6.3「补交与幂等」：补交复用唯一索引、不新增表/列；`nonce` 明确为追溯串而非幂等键；补对账 SQL 与 `pending.bad-*.json` 隔离回收路径；**表结构零变更** |
| v1.3 | 2026-11-02（W4） | `submissions` 新增可空列 `is_correct`（幂等迁移）与 `answer` 多选 JSON 序列化；收卷单事务批量回填；`questions.correct` 口径扩到 `"A,C"` / 填空文本；补判对人数对账 SQL（§6.4）；**仍不建 `events` 表** |
| v1.4 | 2026-11-02（W5） | 新增 `events` 审计表（§3.5）与 fire-and-forget 写入（§6.5）；恢复读路径由占位转正（§6.2，含 `is_correct` / `null_correct_count`）；对账 SQL 增事件流水；**表结构只增不改** |
| v1.5 | 2026-11-28（v1.14） | `submissions` 新增可空列 `score REAL`（多选部分给分）；迁移幂等；收卷回填改为 `backfill_judgments` 同事务写 `is_correct + score`；`export_csv.py` 增 `students.csv` 与每题得分列；**不新增表** |
| v1.6 | 2026-11-28（v1.19） | 新增 `room_tombstones` 表（房间删除墓碑，防止内置房间重启复活）；`rooms` 继续保留 `owner_*`（v1.18 已加）；`rooms` 表结构零变更 |
