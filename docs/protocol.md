# ClassLive 应用层协议（v1.25）

> 维护人：成员 A（协议与连接层）
> 状态：**v1.25 生效（私聊不受禁言/答题锁定、观测台与私聊隔离、未送达不落库、`chat.max_chars` 服务端生效、`has_more` 边界修正）；v1.0 的错误码 1001~1010 语义未变**
> 适用范围：`protocol/`、`server/`、`clients/`、`demo/`、`web/` 全部模块。代码与本文档不一致时，以本文档为准并立即修代码。
> 实现对照：`protocol/framing.py`、`protocol/messages.py`、`protocol/errors.py`

---

## 1. 帧格式

```text
 0        1        2        3        4        5                    N
+--------+--------+--------+--------+--------+--------------------+
|        LEN (4 bytes, big-endian)    | VER 1B |  BODY (UTF-8 JSON) |
+--------+--------+--------+--------+--------+--------------------+
```

| 项 | 规则 |
|----|------|
| `LEN` | 4 字节无符号大端，值 = `1 + len(body_bytes)`，**包含 VER** |
| `VER` | 1 字节，固定 `0x01` |
| `BODY` | UTF-8 编码的 JSON 对象（服务端/客户端都必须收到 JSON object） |
| 最大帧 | `LEN <= 65536`（64 KB）；超过即 `E_FRAME_TOO_LARGE(1008)` |
| 最小帧 | `LEN >= 5`（VER 至少 1 字节，body 可为空） |
| 空 body | 允许，解析为 `{}`；随后由 `messages.validate` 判定字段缺失 |
| 未知 VER | 视为协议错误，回 `E_BAD_REQUEST(1009)` 后断开 |

**解析约定**（`framing.decode`）：

1. 输入是「已收到的全部字节」，返回 `(msg, rest)`；`rest` 是尚未消费的尾部字节，调用方负责继续拼接。
2. 数据不足一个完整帧 → 抛 `IncompleteFrame`，调用方继续 `recv`，**不得**当作错误断开。
3. 长度非法 / 版本不符 / JSON 解析失败 / body 不是对象 → 抛 `ProtocolError`，调用方回 `ERROR` 并关闭连接。
4. 只解析到 `LEN` 就能判定超限：一旦 `LEN > 65536` 立即抛 `1008`，不等待超大 body 传输完成。
5. 必须支持：粘包（一次 `recv` 多个帧）、半包（一个帧跨多次 `recv`）、空 body、恰好 65536 字节。

---

## 2. 通用字段（所有 BODY 必带）

| 字段 | 类型 | 说明 |
|------|------|------|
| `msg_id` | string | 发送方生成，`uuid4().hex`；服务端回包用 `ref_msg_id` 引用它 |
| `type` | string | 消息类型，见第 3 节；必须在 35 类之内 |
| `ts` | int | 发送方 UTC 毫秒时间戳，**仅用于日志，不参与业务判定** |
| `room_id` | string | 房间标识。**v1.13**：单机支持多房间，`JOIN` 可指定任意已存在房间；业务消息必须与连接当前房间一致，否则回 `1001`；`ROOM_CREATE`/`ROOM_CLOSE` 中该字段表示**目标房间** |

命名约定：字段名一律小写下划线；布尔值必须是 JSON `true/false`，不得用 0/1；整数不得用字符串。

---

## 3. 消息清单（35 类）

### 3.1 客户端 → 服务端（16 类）

#### JOIN
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `student_id` | string | 是 | 学生学号；老师端使用固定工号（示例 `T01`） |
| `nickname` | string | 是 | 显示名，非空 |
| `role` | string | 是 | `student` 或 `teacher` |
| `client_ver` | string | 是 | 客户端版本标识，如 `classlive-1.0` |
| `token` | string | 是 | 会话凭证；重连必须携带同一 token 才能认领旧会话 |
| `code` | string | 否，v1.24 | 课堂口令。仅当服务端配置 `student.code` 非空时校验：学生缺省或不等 → `1002`；教师忽略该字段 |

> 同一 `student_id` 已在线：token 一致则**认领旧会话并关闭旧连接**；token 不一致且旧会话仍 `OPEN/SUSPECT` 回 `1002`。
> 例外（变更日志 R5）：旧会话已 `DEAD`（连接确认断开，如学生重启客户端拿到新 token）时，允许以新 token **接管重建**会话，`session_id` 随之更新。

#### SUBMIT
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `qid` | string | 是 | 题号，必须是 `config.json` 中存在的题 |
| `answer` | string \| string[] | 是 | 单选/填空为非空 `str`；多选为 `list[str]`（1~4 个、去重、元素 ∈ 本题 keys）。形状错误回 `1009`，取值越界回 `1007` |
| `nonce` | string | 是 | 客户端生成的重试相关性随机串，用于日志追溯；**不是幂等键**（判重只看唯一索引，见 §6.3） |
| `local_ts` | int | 是 | 客户端本地提交时间（毫秒），仅日志用 |

> **v1.14 判分口径**：单选/填空完全正确得 1，否则 0；多选按
> `max(0, min(1, (命中正确项 − 错选项) / 正确项总数))` 给部分分（漏选按比例、错选扣分）。
> `SUBMIT_ACK` 仍不返回对错，客户端不需要感知该差异。

#### RESYNC
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `qid` | string | 是 | 想同步的题号；允许空串，表示「当前正在进行/最近一题」 |

#### PING
无业务字段（仅通用字段）。建议每 10 秒一次。

#### Q_START
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `qid` | string | 是 | 要开始的题；题面来自 `config.json` 预置或教师上传/编辑后的题目 |
| `duration_s` | int | 否 | **v1.7**：本次答题时长（1~3600 秒）；缺省沿用题目当前时长。覆盖值会成为该题之后的默认时长 |

仅老师可用；学生发送回 `1010`。

#### Q_BATCH
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `qids` | string[] | 是 | 要同时发送的题号，1~20 道、不得重复；教师端看到的顺序即规范顺序 |
| `duration_s` | int | 是 | **本批共用的总时长**（1~3600 秒）；不是每题单独时长 |
| `shuffle` | bool | 否 | **v1.14**：是否按学生随机题序；缺省沿用 `config.room.shuffle_questions`。开启后每个学生收到不同的 `BATCH_STARTED.qids` 顺序，但题号/答案键/统计不变；同一学生重连会得到同一顺序 |

仅老师可用；学生发送回 `1010`。要求当前没有任何 `LIVE` 题，且 `qids` 全部为 `DRAFT`，
否则回 `1004`。成功后这些题同时进入 `LIVE`，共用同一个 `deadline_ts`，
服务端广播 `BATCH_STARTED`；学生端按收到的 `qids` 顺序逐题作答，可在总时长内任意切换/补交未答题。

#### Q_DEFINE
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `qid` | string | 否 | **v1.7**：携带则修改该题（仅 DRAFT 允许），缺省则新建并由服务端分配题号 |
| `qtype` | string | 是 | `single` / `multi` / `fill` |
| `stem` | string | 是 | 题干，≤300 字符 |
| `options` | string[] | 是 | 单选/多选 2~4 项；填空传空数组 |
| `correct` | string | 是 | 单选 `"A"`；多选 `"A,C"`；填空等于 `accept[0]` |
| `accept` | string[] | 否 | 仅填空：1~8 条可接受答案，第一行为标准答案 |
| `duration_s` | int | 是 | 默认答题时长（秒），1~3600 |

仅老师可用；新建时 `qid` 按现有题号顺延（如 `Q6`），校验口径与 `config.json` 完全一致，
非法题面回 `1009`；修改已发题/已收卷题回 `1004`，题号不存在回 `1006`。
成功后向全部老师广播 `Q_DEFINED`，题目立即可被 `Q_START` 使用。

#### Q_DELETE
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `qid` | string | 是 | 要删除的题；仅 `DRAFT` 允许删除 |

仅老师可用。服务端写删除墓碑（重启后内置题也不会从 `config.json` 复活）并广播 `Q_REMOVED`；
删除已发题/已收卷题回 `1004`，题号不存在回 `1006`。

#### Q_CLOSE
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `qid` | string | 是 | 要收卷的题；必须处于 `LIVE`；批量发题时任意一道即可 |

仅老师可用；重复收卷或非 LIVE 回 `1004`。批量发题下收卷为**整批结束**：服务端关闭所有 `LIVE` 题，
并按题逐条广播 `Q_CLOSED`。

#### ROOM_NEW
无业务字段（仅通用字段）。仅老师可用，学生发送回 `1010`。

**v1.17 起 = 另开一个新房间**（不再是原地归档重置）：

1. 服务端生成新房间号 `<当前房间>-2`、`-3`…（`[A-Za-z0-9_.-]{1,64}`，跳过内存与库中已存在的号），
   标题为 `<原标题>（第 N 轮）`；
2. 新房间题库 = 当前房间题库快照（含教师上传的自定义题），全部回到 `DRAFT`、统计归零，
   并立即落库（`rooms` + `questions` + 自定义题与删除墓碑），重启后可恢复；
3. 回 **`ROOM_CREATED`**（`room_id` = 新房间，`previous_room_id` = 旧房间）给**教师端**，
   教师页面/窗口据此切到新房间；
4. 向**旧房间的在线学生**广播 `ROOM_RESET(new_room=true, next_room_id=<新房间>)`：
   学生**不退出、不重连、在线人数不变**，只是收到「老师已开启新课堂」的提醒；
5. 旧房间本身不归档、不重置：房间号、题目、提交与在线学生全部原地保留。

当前房间有 `LIVE` 题时回 `1003`，必须先收卷。学生要进入老师的新房间，必须**先退出旧房间**
（`LEAVE`，桥/服务端才允许换房）再带新房间号重新 `JOIN`。

#### ROOM_LIST（v1.13）
无业务字段（仅通用字段）。仅老师可用；返回 `ROOM_LIST_RESULT`。
`room_id` 填当前连接所在房间即可，服务端会返回**全部**房间的快照。

#### ROOM_CREATE（v1.13）
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `room_id` | string | 是 | **新房间**标识，`[A-Za-z0-9_.-]{1,64}`；`@` 保留给归档房间号 |
| `title` | string | 否 | 房间标题，≤64 字符；缺省等于 `room_id` |
| `token` | string | 否，v1.19 | 教师口令。**只在连接尚未 JOIN（服务端一间房都没有）时校验** |
| `owner_id` | string | 否，v1.19 | 房间归属学号，仅未 JOIN 建房时采用 |
| `owner_name` | string | 否，v1.19 | 房间归属显示名，仅未 JOIN 建房时采用 |

仅老师可用。新房间复制 `config.json` 的题库并立即落库（重启后可恢复），回 `ROOM_CREATED`。
房间已存在回 `1009`。建好后教师端应立刻 `JOIN` 该房间（v1.19：新建房间即进入房间）。

> v1.19：服务端一间房都没有时，教师端无法 `JOIN`（房间不存在），此时允许**未 JOIN 的连接**
> 发 `ROOM_CREATE` 创建第一间房；配置了 `teacher.token` 时必须带对 `token`。

#### ROOM_CLOSE（v1.13）
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `room_id` | string | 是 | **要关闭的房间** |

仅老师可用。服务端把该房间数据归档为 `<room_id>@archive-<时间戳>-<随机>` 后从在线列表移除，
回 `ROOM_CLOSED` 并断开该房间全部连接。房间有 `LIVE` 题回 `1003`；房间不存在回 `1001`；
删除别人创建的房间回 `1010`。

> v1.19：内置房间（`config.room` 默认房间与 `config.rooms[]`，归属为空）**也可以删除**，
> 删除后写入 `room_tombstones`，重启不会按 config 重新建出来。删除最后一间房后服务端进入
> 「零房间」状态，`ROOM_LIST_RESULT.rooms` 为空数组，教师端应提示新建房间。

#### CHAT_SEND（v1.23）
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `scope` | string | 是 | `room`=课堂频道，`private`=师生一对一 |
| `to` | string | 否 | `private` 且发送者为教师时必填（目标学号）；学生必须留空，表示发给本房间老师 |
| `text` | string | 是 | 去空白后非空，≤500 字符；服务端按 `len()` 计 |
| `client_msg_id` | string | 是 | 客户端生成，≤64；服务端回显时原样带回，供发送方替换「发送中」 |
| `mentions` | string[] | 否 | 本房间学号或 `@all`；非本房间 ID 由服务端静默过滤，最多 32 个 |
| `anonymous` | bool | 否 | 仅学生、仅 `room` 生效：对同学隐藏身份，教师端仍显示真实学号 |

服务端裁决（客户端置灰只是提示，**不得**作为放行依据）：
- 教师：不受禁言与 LIVE 限制，可私聊任意本房间学生；
- 学生：`room` 需未被禁言、且当前无 `LIVE` 题（`chat.mute_during_live`）；`private` 不受禁言/LIVE 限制，且只能发给老师（带 `to` 回 `1010`）；
- 私聊目标离线（`DEAD`）或写缓冲不可用 → `1015`，且该条不落库；
- 学生发 `private` 时若本房间**没有在线教师**（观测台不算）→ `1015`，不落库、不回显（v1.25）；
- 正文长度以服务端生效的 `chat.max_chars` 为准（`config` 调小后仍会被拒，回 `1009`）；`500` 是**协议层硬上限**（`protocol/messages.py::CHAT_MAX_CHARS`），`chat.max_chars` 只能调小不能调大，超出范围的配置会在启动时被夹回并打 WARNING；
- 禁言/答题锁定只作用于 `room`，`private` 不受影响（v1.25 修复了客户端把两者一起锁死的问题）。

#### CHAT_MUTE（v1.23）
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `scope` | string | 是 | `all`=全员禁言，`student`=单人禁言 |
| `student_id` | string | `student` 时必填 | 目标学号，必须在本房间 |
| `muted` | bool | 是 | `true` 禁言，`false` 解除 |

仅教师可用（否则 `1010`）。禁言只作用于 `room` 频道，**不封私聊**；状态异步落库并广播 `CHAT_STATE`。

#### CHAT_HISTORY（v1.23）
| 字段 | 类型 | 必填 | 说明 |
|------|------|------|------|
| `scope` | string | 是 | `room` 或 `private` |
| `peer_id` | string | 否 | `private` 的会话对象学号；学生传任意值都会被服务端覆盖为自己的学号 |
| `limit` | int | 否 | 1~200，默认 50 |
| `before_seq` | int | 否 | 只取该序号之前的历史（分页用），默认 0 表示不限 |

回 `CHAT_HISTORY_RESULT`，只发给发起请求的那条连接。

### 3.2 服务端 → 客户端（19 类）

#### WELCOME
| 字段 | 类型 | 说明 |
|------|------|------|
| `session_id` | string | 会话 ID（uuid hex），重连后保持不变 |
| `server_ts` | int | 服务端 UTC 毫秒 |
| `heartbeat_s` | int | 客户端 PING 间隔建议值（当前 10） |
| `room_state` | string | `IDLE` / `ACTIVE` / `CLOSED` |
| `restored` | bool | **可选**：服务端启动时从 DB 恢复了上一轮进度（有非 DRAFT 题或提交），教师端据此询问「延续 / 新建」 |
| `last_qid` | string | **可选**：恢复出的最近题号；无历史时为空串 |
| `custom_questions` | object[] | **可选，仅老师端（v1.6，兼容保留）**：本房间已上传的自定义题目，旧版字段 |
| `questions` | object[] | **可选，仅老师端（v1.7）**：本房间全量题目快照 `{qid,qtype,stem,options,correct,accept,duration_s,state}`；`state`（**v1.10**，`DRAFT`/`LIVE`/`CLOSED`）供教师端重启后区分「未发题 / 答题中 / 已收卷」，避免对已收卷题重复发题 |
| `teacher_online` | bool | **可选，v1.19**：本房间是否有老师在线的；学生端据此首屏提示「当前老师不在线」 |
| `chat_enabled` | bool | **可选，v1.23**：本服务端是否开启聊天（`chat.enabled`） |
| `chat_max_chars` | int | **可选，v1.23**：单条正文上限（字符数） |
| `chat_can_broadcast` | bool | **可选，v1.23**：当前角色能否在课堂频道发言（教师恒为 true） |
| `chat_mute_all` | bool | **可选，v1.23**：是否全员禁言 |
| `chat_muted` | bool | **可选，v1.23**：本人是否被禁言（仅学生有意义） |
| `chat_locked` | bool | **可选，v1.23**：是否答题进行中（频道对学生只读）；刷新页面后首屏据此恢复输入框状态 |

#### Q_STARTED
| 字段 | 类型 | 说明 |
|------|------|------|
| `qid` | string | 题号 |
| `qtype` | string | **可选**：`single` / `multi` / `fill`，缺省 `single`；旧客户端忽略此字段即可 |
| `stem` | string | 题干（纯文本） |
| `options` | string[] | 选项文本，顺序对应 A、B、C、D；填空题为空数组 |
| `deadline_ts` | int | **服务端**计算的截止时间（UTC 毫秒） |
| `server_ts` | int | 本条消息发出时的服务端时间 |

> 客户端倒计时 = `deadline_ts - server_ts`，收到后用本地单调时钟递减；不参与「是否超时」的判定。

#### BATCH_STARTED
| 字段 | 类型 | 说明 |
|------|------|------|
| `qids` | string[] | 本批题号，顺序即作答顺序 |
| `questions` | object[] | `[{qid, qtype, stem, options}]`，学生端按顺序渲染，避免逐题等待 |
| `deadline_ts` | int | **整批共用**的服务端截止时间（UTC 毫秒），等于本次 `started_at + duration_s` |
| `server_ts` | int | 本条消息发出时的服务端时间 |
| `submitted_qids` | string[] | **可选，仅学生端 JOIN 补发**：该生已提交的题号；客户端从第一道未答题继续 |

> **v1.8**：一次 `Q_BATCH` 广播一条 `BATCH_STARTED`；批内每道题的 `STATS` 仍逐题推送
> （老师端按 `qid` 缓存并随题目条切换展示）。收卷/到点时按题逐条广播 `Q_CLOSED`。
> 中途加入的学生收到 `BATCH_STARTED`，可继续作答本批中自己尚未提交的题。
> **v1.14**：`Q_BATCH.shuffle=true` 时，学生端收到的是按「房间+学号+本批」稳定洗牌后的
> `qids/questions`；教师端仍收到 `Q_BATCH.qids` 的规范顺序。题目内容与判分完全不变。

#### Q_DEFINED
| 字段 | 类型 | 说明 |
|------|------|------|
| `qid` | string | 服务端分配的自定义题号 |
| `qtype` | string | `single` / `multi` / `fill` |
| `stem` | string | 题干 |
| `options` | string[] | 选项文本；填空为空数组 |
| `correct` | string | 标准答案（多选为逗号串） |
| `accept` | string[] | 填空可接受答案；选择题为空数组 |
| `duration_s` | int | 答题时长（秒） |

> 仅发给老师端；学生端只会在老师 `Q_START` 后收到 `Q_STARTED`。

#### Q_REMOVED
| 字段 | 类型 | 说明 |
|------|------|------|
| `qid` | string | 被删除的题号 |

> **v1.7**：仅发给老师端。教师端收到后从题目条移除该题并同步预览。
> 已提交的作答记录不删除，仍保留在 `submissions`（可按归档房间复盘）。

#### SUBMIT_ACK
| 字段 | 类型 | 说明 |
|------|------|------|
| `qid` | string | 题号 |
| `accepted` | bool | 固定 `true`（成功路径） |
| `server_seq` | int | 服务端全局递增序号，用于日志排序 |

#### SUBMIT_DUP
| 字段 | 类型 | 说明 |
|------|------|------|
| `qid` | string | 题号 |
| `first_submit_ts` | int | 首次成功提交的服务端时间（毫秒） |

> **重复提交是正常业务语义，不是错误**：不回 `ERROR`、不回 `1004`。

#### STATS
| 字段 | 类型 | 说明 |
|------|------|------|
| `qid` | string | 题号；**允许空串**，表示房间尚无题目 |
| `counts` | object | `{"A": n, "B": n, "C": n, "D": n}`，缺省选项也带 0 |
| `total` | int | 各选项**被选次数**之和；多选下一张票可计多次，故 `total ≥ submitted` |
| `submitted` | int | 已提交人数（按 `student_id` 去重），**不随多选增加** |
| `correct_count` | int | **可选**：已提交中判为正确的人数；未判分/无正确答案时省略 |
| `avg_score` | float | **可选（v1.14）**：已提交者的平均得分 0~1；多选漏选会体现为小于 1 的平均分。旧客户端忽略该字段 |
| `online` | int | 当前在线学生数（不含老师、不含 `DEAD` 会话） |
| `qtype` | string | **可选**：当前题题型 `single` / `multi` / `fill`，供老师端按题型切换展示；无题目时省略 |
| `wrong_answers` | array | **可选，仅 `fill` 且仅发给老师端**：`[{"student_id": "...", "nickname": "...", "answer": "..."}]`，取 `is_correct = 0` 的提交，按提交顺序最多 20 条 |
| `answer_students` | object | **可选，仅发给老师端**：`{答案: [{"student_id": "...", "nickname": "..."}]}`；单选/多选键为选项字母，填空键为归一化答案（与服务端 `freq` 口径一致），供老师端点击选项/答案下钻 |
| `online_students` | array | **可选，仅发给老师端（v1.9）**：`[{"student_id": "...", "nickname": "..."}]`，当前连接正常的学生；老师端点击「在线学生」卡片展示 |
| `submitted_students` | array | **可选，仅发给老师端（v1.9）**：`[{"student_id": "...", "nickname": "..."}]`，本题已提交学生（按提交顺序去重）；老师端点击「已提交 / 在线」卡片展示 |
| `teacher_online` | bool | **可选，v1.19，仅发给学生端**：本房间是否有老师在线的。服务端在老师上下线时推一条精简 `STATS`（`qid=""`、`counts={}`、`total=0`、`submitted=0`，只带 `online` 与 `teacher_online`），学生端据此提示「当前老师不在线」 |

> 填空题的 `counts` 为空对象；答对人数见 `correct_count`，答错人数 = `submitted - correct_count`。
> `wrong_answers` 只随 `STATS` 发给 `role=teacher`，学生端不会收到其他同学的答案。
> **v1.19**：带 `teacher_online` 的精简 `STATS` 只发给学生，不含名单/答案类字段。
> **v1.10**：教师 `JOIN` 后，服务端会为每道非 `DRAFT` 题各补发一条 `STATS`，教师端重启后点开旧题仍能看到最终票数。

> 第 1 周没有独立的 `ONLINE` 消息，在线人数变化复用 `STATS`，只推送给老师端。

#### Q_CLOSED
| 字段 | 类型 | 说明 |
|------|------|------|
| `qid` | string | 题号 |
| `final_counts` | object | 冻结后的最终票数 |
| `correct` | string | **恒为 `str`**：单选 `"A"`~`"D"`；多选按键字典序逗号连接（如 `"A,C"`）；填空为 `accept[0]` |
| `avg_score` | float | **可选（v1.14）**：本题已提交者的平均得分 0~1（含多选部分分）；无提交时为 `0.0` |

> **`reason` 不在广播字段内**：收卷原因（`manual` / `deadline`）只写入服务端日志
> （`Q_CLOSED qid=… reason=…`）。W2 方案 A1 曾写"广播 `Q_CLOSED.reason=deadline`"，与
> §10"字段零变更"冲突；实现按 §10 执行，验收以"日志仅一行 `reason=deadline`"为准。
> 若后续确需该字段，按第 12 节流程先改变更日志再改代码。

#### RESYNC_STATE
| 字段 | 类型 | 说明 |
|------|------|------|
| `room_state` | string | `IDLE` / `ACTIVE` / `CLOSED` |
| `qid` | string | 当前或最近一题；允许空串 |
| `deadline_ts` | int \| null | **当前 LIVE 题**的截止时间；无 LIVE 题时为 `null`。注意它与请求的 `qid` **不一一对应**：请求历史题（已 CLOSED）时 `qid` 回显该历史题、`deadline_ts` 仍取自当前 LIVE 题（可能为 `null`），客户端不得据此判断该历史题是否超时 |
| `my_submission` | object \| null | `{answer, submit_ts, seq}`；未提交为 `null` |

#### PONG
| 字段 | 类型 | 说明 |
|------|------|------|
| `server_ts` | int | 服务端 UTC 毫秒 |

#### ROOM_RESET
| 字段 | 类型 | 说明 |
|------|------|------|
| `room_state` | string | 旧房间当前状态（v1.17 起不再被重置，通常为 `IDLE` 或 `CLOSED`） |
| `archived_room_id` | string | 旧数据的归档房间号；v1.17 起 `ROOM_NEW` 不归档，固定为空串（旧服务端仍可能给值） |
| `new_room` | bool（可选，v1.15 引入，v1.17 定语义） | `true` 表示「老师已在新房间上课」，需配合 `next_room_id` 使用 |
| `next_room_id` | string（可选，v1.17） | 老师所在的新房间号；学生点击「退出并加入新课堂」后用它重新 `JOIN` |
| `next_room_title` | string（可选，v1.17） | 新房间标题，仅用于展示（不参与校验） |

> v1.17 起这条消息**只发给旧房间的学生**，是纯提醒：客户端不清题面、不退出、不重连，
> 保持「已加入」与在线状态；面板上给出醒目提示与新房间号，并提供「退出并加入新房间」动作
> （必须 `LEAVE` 之后再以新房间号 `JOIN`，桥只在未加入时才允许换房）。
> 浏览器桥仍会清空 `last_q`/`last_batch`/`submitted_qid`，避免换房后重放旧题。
> 未携带 `next_room_id` 的旧服务端消息按「仅提示」处理。

#### ROOM_LIST_RESULT（v1.13）
| 字段 | 类型 | 说明 |
|------|------|------|
| `rooms` | object[] | 房间快照数组，按 `room_id` 字典序 |

`rooms` 元素：

| 字段 | 类型 | 说明 |
|------|------|------|
| `room_id` | string | 房间标识 |
| `title` | string | 房间标题 |
| `room_state` | string | `IDLE` / `ACTIVE` / `CLOSED` |
| `online` | int | 当前在线学生数（教师不计入） |
| `capacity` | int | 每房间学生配额；`0` 表示不限制 |
| `live_qid` | string | 当前 `LIVE` 题号；无则空串 |

> 该消息只发给发起请求的教师连接，不广播。

#### ROOM_CREATED（v1.13）
| 字段 | 类型 | 说明 |
|------|------|------|
| `room_id` | string | 新房间标识 |
| `title` | string | 房间标题 |
| `room_state` | string | 新建后固定为 `IDLE` |
| `previous_room_id` | string（可选，v1.17） | 由 `ROOM_NEW` 触发时的旧房间号，供教师端提示；`ROOM_CREATE` 触发时缺省 |

> v1.17 起 `ROOM_NEW` 也用它作为回包：教师端收到后必须切到 `room_id` 指向的新房间
> （浏览器跳 `/teacher?room=<新房间>`，桌面端重连并重新 `JOIN`）。

#### ROOM_CLOSED（v1.13）
| 字段 | 类型 | 说明 |
|------|------|------|
| `room_id` | string | 被关闭的房间 |
| `archived_room_id` | string | 归档后的房间号（`<room_id>@archive-...`），供导出复盘 |

> 服务端先回执再断开该房间的全部 TCP；客户端收到后应提示「房间已关闭」并停止重连。

#### CHAT_MESSAGE（v1.23）
| 字段 | 类型 | 说明 |
|------|------|------|
| `seq` | int | **房间内**单调递增；客户端按它排序、按 `(scope, seq)` 去重 |
| `scope` | string | `room` / `private` |
| `sender_id` | string | 发送者学号；服务端从会话取，忽略客户端传入值。匿名消息对学生为 `""` |
| `sender_name` | string | 显示名；匿名消息对学生为 `匿名同学` |
| `sender_role` | string | `student` / `teacher` |
| `to` | string | 私聊目标学号；频道消息为空串 |
| `text` | string | 正文 |
| `mentions` | string[] | 已被服务端过滤过的提及列表（含 `@all`） |
| `anonymous` | bool | 是否为匿名频道消息（教师端可见真实身份） |
| `ts` | int | 服务端毫秒时间戳；客户端显示时间一律用它，不用本地时钟 |
| `client_msg_id` | string | 可选：发送者自己的副本携带，其他人不保证有 |

私聊只投给「本房间教师会话」或「目标学生连接」，**绝不进入全班广播路径**。

#### CHAT_STATE（v1.23）
| 字段 | 类型 | 说明 |
|------|------|------|
| `mute_all` | bool | 当前是否全员禁言 |
| `locked` | bool | 当前是否有 `LIVE` 题（频道对学生只读） |
| `max_chars` | int | 单条正文上限 |
| `can_broadcast` | bool | 学生能否在频道发言（`chat.student_can_broadcast`） |
| `muted_ids` | string[] | **仅教师帧**：当前单人禁言名单 |
| `muted` | bool | **仅学生帧**：自己当前是否被禁言（`mute_all` 或命中单人名单） |

禁言/答题状态变化时推送；`WELCOME` 另带 `chat_enabled` / `chat_max_chars` / `chat_can_broadcast` / `chat_mute_all` / `chat_muted` / `chat_locked` 作为首屏状态。

#### CHAT_HISTORY_RESULT（v1.23）
| 字段 | 类型 | 说明 |
|------|------|------|
| `scope` | string | 同请求 |
| `peer_id` | string | 同请求（学生被纠正为自己的学号） |
| `messages` | object[] | `CHAT_MESSAGE` 数组，按 `seq` 升序；匿名条目对学生会脱敏 |
| `has_more` | bool | 是否可能还有更早的消息 |

#### ERROR
| 字段 | 类型 | 说明 |
|------|------|------|
| `code` | int | 1001~1013，见第 4 节 |
| `msg` | string | 可读错误信息（中文） |
| `ref_msg_id` | string | 触发错误的客户端消息 `msg_id`；无法解析时为空串 |

---

## 4. 错误码

| 码 | 名称 | 触发场景 |
|----|------|----------|
| 1001 | `E_ROOM_NOT_FOUND` | 房间不存在；或业务消息的 `room_id` 与连接当前房间不一致 |
| 1002 | `E_AUTH_FAILED` | token 不匹配；未 JOIN 就发业务消息 |
| 1003 | `E_ROOM_LOCKED` | 有 `LIVE` 题时请求 `ROOM_NEW` / `ROOM_CLOSE`；其余场景仍为预留位 |
| 1004 | `E_Q_NOT_LIVE` | 题目未开始 / 已结束 / 重复发题 / 重复收卷 |
| 1005 | `E_DEADLINE_PASSED` | 超过 `deadline_ts` 仍提交 |
| 1006 | `E_UNKNOWN_QID` | 题号不存在 |
| 1007 | `E_INVALID_ANSWER` | 答案不在本题选项范围内 |
| 1008 | `E_FRAME_TOO_LARGE` | 帧长度 > 64 KB |
| 1009 | `E_BAD_REQUEST` | JSON 非法、字段缺失/类型错误、未知消息类型 |
| 1010 | `E_ROLE_FORBIDDEN` | 学生发 `Q_START` / `Q_CLOSE`，老师发 `SUBMIT` |
| 1011 | `E_PERSIST_FAILED` | **v1.11** 服务端状态写入/读取数据库失败；`msg` 含可执行详情，教师端必须原样展示 |
| 1012 | `E_RATE_LIMITED` | **v1.12** 单连接消息速率超过令牌桶（全局 30 突发 / 20 条每秒；`SUBMIT` 另给 20 突发）。客户端应退避后重试，不得把该错误当成提交失败终态 |
| 1013 | `E_ROOM_FULL` | **v1.13** 房间在线学生数达到 `server.max_room_students`；客户端应提示换教室，不要对同一房间重试 |
| 1014 | `E_CHAT_MUTED` | **v1.23** 学生被全员/单人禁言，或答题进行中（`chat.mute_during_live`）发频道消息。客户端把提示显示在聊天区，不要当成整条连接故障 |
| 1015 | `E_CHAT_TARGET_OFFLINE` | **v1.23** 私聊目标学生不在线（`DEAD`）或写缓冲不可用；消息未送达且不落库，教师端应提示「已离线」 |

规则：

- 错误码常量唯一定义在 `protocol/errors.py`，业务代码禁止硬编码数字。
- `ERROR` 只作为对**某条请求**的应答，必须带 `ref_msg_id`。
- `SUBMIT_DUP` 不属于错误码体系。

---

## 5. 四个状态机

### 5.1 房间（RoomManager）

```text
IDLE ──(老师 Q_START)──→ ACTIVE ──(Q_CLOSE / 截止收卷)──→ 有 DRAFT 题 ? IDLE : CLOSED
```

> 与实施方案 3.6 的差异见第 11 节变更日志 R1。

### 5.2 题目（每个 qid 一个实例）

```text
DRAFT ──(Q_START)──→ LIVE ──(Q_CLOSE 或 deadline 到达)──→ CLOSED
```

- 单题发题时同时只能有一道 `LIVE` 题，重复 `Q_START` 回 `1004`；
  批量发题时同批多题同时 `LIVE`，共用同一个 `deadline_ts`，任意一题收卷或到点即整批结束。
- 收卷时冻结计数 → 按题广播 `Q_CLOSED` → 数据库已有记录（不额外写状态）。

### 5.3 学生（会话维度）

```text
NEW ──(JOIN)──→ JOINED ──(收到 Q_STARTED)──→ ANSWERING ──(SUBMIT_ACK)──→ ANSWERED
                    ▲                                                        │
                    └────────────(重连认领 JOIN)── RECONNECTED ←─────────────┘
```

- 重连后 `RESYNC_STATE.my_submission != null` 表示已计过票，**不得再提交**。
- `pending` 补交只在 `WELCOME` 后的 `RESYNC` 分支触发，最多 3 次（见 R9）。

### 5.4 连接（每条 socket）

```text
CONNECTING ──(JOIN/WELCOME)──→ OPEN ──(30s 无任何消息)──→ SUSPECT ──(60s)──→ DEAD
```

- `SUSPECT` 只是标记，会话仍计入 `online`（第 1 周口径：`DEAD` 才剔除）。
- `DEAD` 时服务端**立即关闭 socket 并广播 `STATS`**（在线人数马上回落），但**会话保留 `dead_after_s`（60 s）**后才由心跳扫描真正移除。
  - 保留期内存量的是「会话凭证」，不是「在线状态」：`online` 与广播都不再包含它。
  - 保留期的唯一用途是让同号同 token 的重新 `JOIN` 能认领旧 `session_id`，见 §7 与变更日志 R5。
- 收到任意合法消息都会刷新 `last_seen`，并把 `SUSPECT` 恢复为 `OPEN`。
- 干净断开（关窗口 / 进程被杀 / `shutdown`）与心跳超时走同一套处理：只标记 `DEAD` + 起算保留期，不删除会话。

---

## 6. 幂等与去重

三层防护，任何一层单独失效都不会重复计票：

1. **客户端**：`pending.json` 记录未确认提交（W3 起启用，见 R9）。
2. **服务端内存**：`StatsAggregator` 持锁维护 `(qid, student_id)` 集合。
3. **数据库**：`UNIQUE(room_id, qid, student_id)` + `INSERT OR IGNORE`，`rowcount == 0` 即重复。

服务端处理 `SUBMIT` 的顺序（**数据库先行**）：

```text
校验 qid LIVE / deadline / answer
  → store.insert_submission(...)          # 唯一索引是最终裁决
  → False：回 SUBMIT_DUP(first_submit_ts)，不更新内存计数
  → True ：stats.on_submit(...)，回 SUBMIT_ACK，广播 STATS
```

> **判定与落库必须原子**：`RoomManager.submit_window(qid)` 在房间锁内**重新采集服务器时间**并完成「LIVE + 未过 deadline」判定
> 并保持锁直到 `insert_submission` 返回；收卷（`Q_CLOSE` 与到点收卷）在同一把锁上改写题目状态。
> 于是二者严格串行——要么收卷先发生（提交回 `1004`/`1005`），要么提交先完成（收卷的最终计数已包含它），
> 不存在「题目已 `CLOSED` 却按陈旧 `LIVE` 接受提交」的窗口（变更日志 R6）。

---

## 7. 心跳与断线重连

| 项 | 值 |
|----|----|
| 客户端 PING 间隔 | 10 s |
| 服务端 PONG | 立即回，不带业务数据 |
| SUSPECT 阈值 | 30 s |
| DEAD 阈值 | 60 s |
| 客户端重连退避 | 1 / 2 / 4 / 4 / 4 s，最多 5 次 |

重连流程：

```text
recv 异常 / 心跳超时
  → 退避重连
  → JOIN(student_id, token)        # 同号同 token 认领旧 session_id
  ← WELCOME
  ← Q_STARTED（若当前有 LIVE 题）
  → RESYNC(qid=pending.qid 或 "")   # 客户端唯一入口：收到 WELCOME 后发一次
  ← RESYNC_STATE(room_state, qid, deadline_ts, my_submission)
  → 若 my_submission == null 且题目仍 LIVE：补交（第 3 周）
```

> RESYNC 只在客户端 `WELCOME` 分支发出（`clients/net_client.py` 的重连循环只重发 JOIN），避免同一轮重连出现两轮 `RESYNC/RESYNC_STATE`（冗余 `SUBMIT` 会把 `pending.attempts` 多计一次）。

- 干净断开（关窗口 / 进程被杀）与网络分区走同一套保留期：会话 `DEAD` 后仍保留 60 s，期间同 token 的 `JOIN` 认领旧 `session_id` 并置 `RECONNECTED`（变更日志 R5）。客户端的断线补交（第 3 周）因此不依赖「TCP 恰好未探测到断开」这种偶然条件。
- 保留期到期（`scan()`）后会话才真正移除；此后同号 `JOIN` 只能新建会话、`session_id` 变化，`RESYNC_STATE.my_submission` 仍可据数据库判定是否已计票。
- 服务端不依赖老师在线：老师掉线不影响学生答题，老师重连后继续收到 `STATS`。
- 时间权威：`deadline_ts` 只由服务端产生，客户端不得本地判定超时。

---

## 8. 广播与应答规则

| 消息 | 接收方 |
|------|--------|
| `WELCOME` / `PONG` / `ERROR` / `SUBMIT_ACK` / `SUBMIT_DUP` | 仅请求方 |
| `Q_STARTED` | 全部学生 + 全部老师；**中途加入者也会补发当前 LIVE 题** |
| `BATCH_STARTED` | 全部学生 + 全部老师；**中途加入者按已提交题号补发** |
| `STATS` | 仅老师端；批量发题时对每道 LIVE 题各推一条 |
| `Q_CLOSED` | 全部学生 + 全部老师 |

`STATS` 推送时机：有效提交后、在线人数变化（加入/断开/DEAD）、发题、收卷。

---

## 9. 冻结接口签名

### protocol

```python
framing.encode(msg: dict) -> bytes
framing.decode(buf: bytes) -> tuple[dict, bytes]
messages.make(msg_type: str, room_id: str, **fields) -> dict
messages.validate(msg: dict) -> None            # 失败抛 ProtocolError
errors.ProtocolError(code: int, msg: str | None = None, ref_msg_id: str | None = None)
errors.IncompleteFrame
```

### server

```python
Connection.send(msg: dict) -> bool
Connection.recv_loop(on_msg) -> None
SessionRegistry.bind(student_id, token, conn, *, nickname="", role="student") -> str
SessionRegistry.rebind(student_id, token, conn) -> bool
SessionRegistry.online_count(role="student") -> int
SessionRegistry.remove_conn(conn) -> Session | None   # 只标记 DEAD 并保留会话，不删除
SessionRegistry.scan(now=None) -> tuple[list[Session], list[Session], list[Session]]  # (SUSPECT, DEAD, 保留期到期移除)
RoomManager.submit_window(qid) -> contextmanager  # 锁内取时间并判定 LIVE/deadline，锁保持到 with 结束；yield (question, now_ms)
RoomManager.start_question(qid) -> Question
RoomManager.close_question(qid) -> Question
RoomManager.snapshot() -> dict
StatsAggregator.on_submit(qid, student_id, answer) -> tuple[bool, dict]
StatsAggregator.snapshot(qid) -> dict
Store.insert_submission(room_id, qid, student_id, answer, nonce, submit_ts, seq) -> bool
TimerScheduler.schedule_at(ts_ms, callback, key="") -> None
TimerScheduler.cancel(key) -> None
```

> 实施方案 5.2 中的 `RoomManager.join(...)` 在实现中不存在：加入房间是会话层职责，由 `SessionRegistry.bind` 处理；房间本身由服务端启动时创建。此处按实现冻结为**无 join 方法**。

### clients

```python
NetClient.connect() -> bool
NetClient.join(student_id, nickname, role, token=None) -> bool
NetClient.send(msg: dict) -> bool
NetClient.on_message(callback) -> None
NetClient.on_state(callback) -> None
NetClient.start_heartbeat() -> None
NetClient.close() -> None
```

`PendingStore`（第 3 周交付，属**客户端本地状态**，不在线上协议冻结范围，见 R9）：

```python
PendingStore(root: Path, student_id: str)
PendingStore.load() -> dict | None                     # 损坏/版本不符 → 隔离为 pending.bad-<ts>.json 并返回 None
PendingStore.save(*, qid, qtype, answer, state, nonce="") -> dict
PendingStore.mark_sent(nonce: str) -> None
PendingStore.record_attempt(code: int | None = None) -> int
PendingStore.note_error(code: int | None) -> None
PendingStore.clear(reason: str = "") -> None
flush_decision(pending: dict | None, resync: dict, *, auto_submit_draft=False) -> str  # wait/landed/dead/give_up/flush
flush_delay() -> float                                 # 0~0.3s 抖动
```

---

## 10. 消息样例

JOIN：

```json
{"msg_id":"6f1c...","type":"JOIN","ts":1793500000000,"room_id":"demo-room",
 "student_id":"S001","nickname":"张三","role":"student",
 "client_ver":"classlive-1.0","token":"9a2b..."}
```

WELCOME：

```json
{"msg_id":"...","type":"WELCOME","ts":1793500000123,"room_id":"demo-room",
 "session_id":"d4e5...","server_ts":1793500000123,"heartbeat_s":10,"room_state":"IDLE"}
```

STATS（无题目时的在线刷新）：

```json
{"msg_id":"...","type":"STATS","ts":1793500000456,"room_id":"demo-room",
 "qid":"","counts":{"A":0,"B":0,"C":0,"D":0},"total":0,"submitted":0,"online":3}
```

---

## 11. 变更日志

| 版本 | 时间 | 变更 | 说明 |
|------|------|------|------|
| v0.9 | 第 1 周周一 | 第 3 章原文落进本文档 | 作为实现草案 |
| v1.0-rc | 2026-11-01 | 逐条核对 15 类消息字段与代码实现 | 加入 R1~R4 澄清，字段名/类型未改 |
| v1.0 | 第 1 周周三 M0 | 三人会议拍板，正式冻结 | 冻结后字段只增不改 |
| v1.1 | 2026-11-01 | 会话保留期与提交原子性两处语义澄清 | 新增 R5、R6；**字段与错误码不变**，客户端无需改动 |
| v1.1 | 第 2 周 M2 | 演示面板以第二个 teacher 加入（多老师并存） | 新增 R7；**字段与错误码零变更**，客户端无需改动 |
| v1.2-rc | 第 3 周 W3 | 多题型字段定稿（R8，仅文档预登记） | 代码/字段/错误码均未动；`client_ver` 仍 `classlive-1.0`，W4 才生效 |
| v1.2 | 2026-11-02 | R8 多题型契约由预登记转为**生效**（W4 落代码） | 仅增可选字段（`Q_STARTED.qtype`、`STATS.correct_count`）与放宽 `SUBMIT.answer` 形状；**未新增消息类型/错误码**；`client_ver=classlive-1.2` |
| v1.1+ | 第 3 周 W3 | 客户端本地补交缓存（R9，非线上协议） | 新增本地文件 `pending.json`；**线上零变更**（仍 15 类、1001~1010） |
| v1.2 | 第 4 周 W5 | 服务端重启恢复与审计事件两处实现澄清 | 新增 R10、R11；**线上协议零变更**（15 类消息、1001~1010、`client_ver=classlive-1.2` 均不变） |
| v1.3 | 2026-11-25 | 教师新建课堂：归档旧房间后从零开始 | 新增 `ROOM_NEW` / `ROOM_RESET` 与 `WELCOME.restored/last_qid` 可选字段；启用 `1003`，其余错误码不变 |
| v1.4 | 2026-11-25 | 老师端填空题呈现改造 | 新增 `STATS.qtype` 与 `STATS.wrong_answers` 可选字段（仅老师端、仅 `fill`）；**未新增消息类型/错误码** |
| v1.5 | 2026-11-25 | 老师端答案下钻 | 新增 `STATS.answer_students` 可选字段（仅老师端）：按答案聚合学生，支持点击选项/答案查看作答人；**未新增消息类型/错误码** |
| v1.6 | 2026-11-25 | 教师上传自定义题目 | 新增 `Q_DEFINE`（老师→服务端）/ `Q_DEFINED`（服务端→老师）与 `WELCOME.custom_questions`；题面校验复用 `config.json` 口径；自定义题目落入 `custom_questions` 表并可跨重启恢复；**错误码不变** |
| v1.7 | 2026-11-25 | 教师增删改题目 + 发题时长 | `Q_DEFINE` 支持可选 `qid` 修改；新增 `Q_DELETE` / `Q_REMOVED`；`Q_START` 支持可选 `duration_s`；`WELCOME.questions` 下发全量题目快照；删除墓碑存于 `question_edits`，重启不复活；**错误码不变** |
| v1.8 | 2026-11-25 | 教师批量发题 | 新增 `Q_BATCH`（老师→服务端）/ `BATCH_STARTED`（服务端→全部）；多题同时 `LIVE`、共用总时长、学生顺序作答；批内任意题收卷/到点即整批结束，按题逐条广播 `Q_CLOSED`；`STATS` 对每题各推一条；**错误码不变** |
| v1.9 | 2026-11-25 | 教师查看在线/已提交名单 | 新增 `STATS.online_students` / `STATS.submitted_students` 可选字段（仅老师端）；**未新增消息类型/错误码** |
| v1.10 | 2026-11-25 | 教师端题目状态独立显示 | `WELCOME.questions[]` 新增可选 `state`（`DRAFT`/`LIVE`/`CLOSED`）；教师 JOIN 时为每道非 `DRAFT` 题补发 `STATS`；**未新增消息类型/错误码** |
| v1.11 | 2026-11-28 | 持久化失败告警 | 新增错误码 `1011 E_PERSIST_FAILED`：服务端状态写库/读库失败时向教师端广播，`msg` 为可执行详情；其余消息类型、字段与 1001~1010 不变 |
| v1.12 | 2026-11-28 | 单连接限流 + STATS 合并 | 新增错误码 `1012 E_RATE_LIMITED`（令牌桶，见 §4）；服务端内部把提交风暴的 `STATS` 按 60ms 窗口合并并补发尾帧，**消息字段与类型不变**，客户端无需改动 |
| v1.13 | 2026-11-28 | 多房间 | 新增 `ROOM_LIST`/`ROOM_CREATE`/`ROOM_CLOSE`（老师→服务端）与 `ROOM_LIST_RESULT`/`ROOM_CREATED`/`ROOM_CLOSED`（服务端→老师），共 **29 类**；`room_id` 从「固定值」改为「已加入的房间」；新增错误码 `1013 E_ROOM_FULL`（每房间学生配额）与配置项 `server.max_room_students`、`config.rooms[]`；旧单房间客户端只需继续发送原 `room_id`，行为不变 |
| v1.14 | 2026-11-28 | 部分给分 + 随机题序 + 分片网关 | `Q_BATCH` 新增可选 `shuffle`；`STATS`/`Q_CLOSED` 新增可选 `avg_score`（0~1，多选漏选按比例得分）；`submissions` 增 `score REAL`；服务端新增 `server/gateway.py`（TCP 前置代理，协议零变更）与 `scripts/run_sharded.py`；**消息类型仍 29 类、错误码不变** |
| v1.15 | 2026-11-28 | 新建课堂视为全新房间 | `ROOM_RESET` 新增可选 `new_room=true`；服务端把旧学生会话标 `DEAD` 并广播 `online=0`，但保留 TCP 供手动重新 `JOIN` 认领；桌面/浏览器学生端收到后回到加入界面且不再自动加入；**消息类型仍 29 类、错误码不变** |
| v1.17 | 2026-11-28 | 新建课堂 = 另开新房间 | `ROOM_NEW` 改为新建 `<当前房间>-N` 房间（题库快照复制、全部 DRAFT、当场落库），回 `ROOM_CREATED(previous_room_id)` 给教师端切房间；旧房间不归档不重置；旧房间学生仅收 `ROOM_RESET(new_room=true, next_room_id, next_room_title)` 提醒，会话与在线人数不变，要进新房间必须 `LEAVE` 后以新房间号重新 `JOIN`；`ROOM_CREATED` 新增可选 `previous_room_id`、`ROOM_RESET` 新增可选 `next_room_id`/`next_room_title`；**消息类型仍 29 类、错误码不变** |
| v1.19 | 2026-11-28 | 可删除的公共房间 + 老师在线状态 | 内置房间（含默认房间）允许教师删除，删除写 `room_tombstones`，重启不再按 config 复活；`ROOM_CREATE` 新增可选 `token`/`owner_id`/`owner_name`，支持零房间时未 JOIN 的教师建第一间房；`WELCOME`/`STATS` 新增可选 `teacher_online`（学生端提示「当前老师不在线」）；教师端「新建课堂」与「新建房间」合并为单一「新建房间」并在建好后自动进入；教师关闭桌面/浏览器端即退出房间，重开回到上次房间；**消息类型仍 29 类、错误码不变** |
| v1.20 | 2026-11-28 | 房间被删后学生不再卡死 | **无协议字段变化**：桥在学生未加入时允许带 `?room=` 直接换房（不再被 JOIN 失败残留的僵尸 TCP 挡住）；学生端收到 `1001`（房间不存在）时关闭 NetClient 自动重连，避免对着已删除房间反复 PING 导致页面「服务器中断，恢复中…」；浏览器学生页把 1001 文案改为「课堂不存在或已被删除」，列表里还有别的课堂时自动带学生过去；错误码与消息类型不变 |
| v1.21 | 2026-11-28 | 换房必须换 TCP | **无协议字段变化**：桥 `_ensure_client` 复用连接前先比对 `client.room_id == session.room_id`，不一致就关掉旧 TCP 重建；此前会话换到 `room-2` 后仍复用绑在已删除 `room` 上的连接，JOIN 一直打到旧房间回 `1001`，页面表现为「加入课堂」反复失败 |
| v1.22 | 2026-11-28 | 教师端批量发题可用性 | **无协议字段变化**：已发/已收卷的题目自动从勾选集合剔除（`pruneChecked`），避免出现“勾不到也取消不掉”的幽灵勾选把「批量发题」永久置灰；新增「全选未发题」按钮与更宽的勾选热区；`批量发题` 的 tooltip 显示已选/未发题数量；桥的 `room_title` 改从大厅房间列表取真实标题（页头不再显示「房间 room-2 · room-2」） |
| v1.25 | 2026-12-07 | 聊天边界修复：私聊不被禁言锁死、观测台隔离、未送达不落库 | ① 客户端不再把「禁言/答题中」的锁定套在私聊上（协议本身一直允许）；② `extra_teacher_ids`（演示观测台）不再收到学生私聊、也不能发言/禁言/查私聊历史，但保留发题/收卷能力；③ 学生私聊时若无在线教师 → `1015` 且不落库（此前回显「已送达」并写库）；④ `chat.max_chars` 在服务端真正生效；⑤ `CHAT_HISTORY_RESULT.has_more` 改为多取一条判断，修掉「恰好等于上限」的误报。**消息类型与错误码不变** |
| v1.24 | 2026-12-07 | 健壮性修复：可选 `to`、错误回显房间、课堂口令、房间上限 | ① `CHAT_SEND.to` 改为**真正可选**（缺省等价空串），此前缺省会 1009，与协议表不符；② `ERROR.room_id` 优先回显请求消息里的 `room_id`（未 JOIN 的连接不再一律回默认房间）；③ `JOIN` 新增可选 `code`，配合 `config.student.code` 做粗粒度课堂口令；④ 新增 `server.max_rooms`（默认 50，超出新建回 `1013`）；⑤ `chat.room_buffer` / `chat.dm_buffer` 可配；⑥ 默认房间被墓碑删除时启动打印 `DEFAULT_ROOM_DELETED` 并列出可用房间。**消息类型仍 35 类、错误码不变** |
| v1.23 | 2026-12-07 | 实时聊天：课堂频道 + 师生私聊 + 禁言 | 新增 6 类消息：`CHAT_SEND` / `CHAT_MUTE` / `CHAT_HISTORY`（上行）与 `CHAT_MESSAGE` / `CHAT_STATE` / `CHAT_HISTORY_RESULT`（下行）；新增错误码 `1014 E_CHAT_MUTED`、`1015 E_CHAT_TARGET_OFFLINE`；`WELCOME` 新增可选 `chat_*` 首屏状态。规则：私聊只投给目标会话（服务端定向，绝不广播）、禁言与 LIVE 只封学生频道不封私聊、私聊记录随房间归档落库、`chat.mute_during_live` 默认答题中暂停学生频道、`chat.single_teacher_per_room` 默认一个房间同时只允许一位老师。**消息类型 29 → 35 类**，兜底通道不变 |
| v1.23 | 2026-11-28 | 测评报告整改（安全/卡死/健壮性） | **无协议字段变化**：①学生换 token 接管旧会话默认拒绝（`server.allow_student_takeover` 可显式放开），房间名额检查与 `bind` 同锁原子化，换房成功后才离开旧房间；②`/api/teacher/login` 增加 5 次/60s 的按 sid+IP 限速（429+Retry-After）与 Origin 校验，`teacher.token` 为空且非本机绑定时桥拒绝启动（`--insecure` 放行）；③桥限流错误码改 1012，多标签页 LEAVE 只退出发起标签，教师会话文件一并回收；④reactor 补齐令牌桶与大厅连接豁免；⑤页面：1012 后一次点击即可重试、通知不再覆盖「去新课堂」入口、localStorage 走安全包装、`ROOM_CREATED` 只跳发起页、恢复弹窗「先不用」不再建房、错误码文案补全 1006/1008/1011/1013；⑥客户端：学号字符集校验、单题提交 8s 确认超时、批量草稿落盘、心跳 silence 判定、批量题模拟学生响应；⑦服务端：配置错误友好退出、心跳扫描自愈兜底、RESYNC 截止时间同源、删房清理 STATS 缓存、未知 qid 不再伪造 A~D 票数、`shuffle:null` 视为缺省 |

> 消息类型数量随版本演进：v1.0~v1.2 为 15 类；v1.3 新增 `ROOM_NEW`/`ROOM_RESET`，v1.6 新增 `Q_DEFINE`/`Q_DEFINED`，v1.7 新增 `Q_DELETE`/`Q_REMOVED`，v1.8 新增 `Q_BATCH`/`BATCH_STARTED`，v1.13 新增 `ROOM_LIST`/`ROOM_CREATE`/`ROOM_CLOSE` 与三个回包，截至 **v1.15 共 29 类**（v1.14/v1.15 只加可选字段，不加类型）。下文历史条目中出现的「15/23 类」均指当时版本口径。

**R1 房间状态回退（实现层扩展）**
实施方案 3.6 的房间图只有 `IDLE → ACTIVE → CLOSED`，但 8.3 演示需要连续发 Q1、Q2。实现约定：收卷后若仍有 `DRAFT` 题，房间回到 `IDLE`，否则才进入 `CLOSED`；题目状态机不变。房间状态对客户端只用于展示，不参与业务判定。

**R2 STATS 允许空 qid**
房间尚无题目时仍需刷新在线人数，因此 `STATS.qid` 允许空串，此时 `counts` 全 0、`total/submitted` 为 0；`online` 始终有效。

**R3 可为 null 的字段**
`RESYNC_STATE.deadline_ts` 与 `RESYNC_STATE.my_submission` 允许 `null`（当前无 LIVE 题 / 尚未提交）。其余字段一律不得为 null。

**R4 JOIN 字段补充说明**
`client_ver` 为必填字段（实施方案 3.3 的 `role(client_ver)` 写法易被误读）；`ERROR.ref_msg_id` 允许空串（服务端无法解析请求 `msg_id` 时）。

**R5 会话保留期：干净断开也能认领（实现修正）**
原先 `SessionRegistry.remove_conn` 在 TCP 干净断开时立即删除会话，导致「同号同 token 认领旧 `session_id`」只在网络分区（TCP 尚未探测到断开）时成立——学生关窗口/进程被杀后重开就无法复用会话，直接冲击第 3 周「17→20 断线补交」。
修正为：`remove_conn` 只标记 `DEAD` 并起算保留期，会话在注册表内保留 `dead_after_s`（60 s），到期由 `scan()` 移除；`online` 与 `STATS` 从一开始就不含 `DEAD`，人数回落速度不变。另补充：旧会话 `DEAD` 期间换 token 的 `JOIN` 视为接管重建（新 `session_id`），避免学生重启客户端（新 token）被保留期挡在门外；旧会话仍 `OPEN/SUSPECT` 时换 token 依旧回 `1002`。

**R6 提交判定与落库原子化（实现修正）**
原先 `_on_submit` 在未持房间锁的情况下读取题目状态与 `deadline_ts`，与锁内执行的收卷存在极小窗口：题目已 `CLOSED` 却可能按陈旧 `LIVE` 接受提交并回 `SUBMIT_ACK`。修正为 `RoomManager.submit_window()`：在房间锁内完成判定并保持锁直到落库返回，与收卷严格串行。协议语义不变（人工收卷后提交回 `1004`，已过 `deadline_ts` 回 `1005`，精确判定见 R12），只是让这条保证在任何并发下都成立。

**R7 多老师并存（第 2 周演示面板）**
演示控制面板 `demo/control_panel.py` 以 `role=teacher`、`student_id="T02"` 的第二个老师身份 `JOIN`，只用于观测：接收 `STATS` / `Q_STARTED` / `Q_CLOSED`，不发送 `Q_START` / `Q_CLOSE`（由老师端 `T01` 负责）。
- 服务端对 `teacher` 角色按 `student_id` 独立建会话，`T01` 与 `T02` 互不影响；`Q_STARTED` / `Q_CLOSED` 广播覆盖全部未 `DEAD` 的会话，因此两个老师端都能看到同一份事件。
- `STATS.online` 只统计 `role=student` 且非 `DEAD` 的会话，老师（含 `T02`）不计入在线人数，口径与 R2 一致。
- 老师版本号、`client_ver`、`token` 等字段沿用 v1.0 定义，**无新增字段、无新增错误码、无消息类型变更**（v1.2 口径：仍 15 类）。

**R8 多题型契约（v1.2 生效，W4 已落代码）**

W4 起 `protocol/messages.py`、`server/room.py`、`server/stats.py`、`server/store.py` 与 `config.json` 题目段按下表实现；`client_ver` 自 W4 起发送 `classlive-1.2`。仍**不新增消息类型与错误码**（v1.2 口径：15 类、1001~1010 不变）。

| 字段 | R8 定稿（W4 已实现） |
|------|----------------------|
| `Q_STARTED.qtype` | **可选** `string` ∈ `single/multi/fill`，缺省 `single`；旧客户端忽略多余字段，新客户端按题型渲染控件 |
| `SUBMIT.answer` | `str` **或** `list[str]`（1~4 个、去重、元素 ∈ 本题 keys）；旧客户端只发 `str`，多选发 `list`。数组**形状层只校验元素类型**，长度 1~4 由语义层判 `1007` |
| `Q_CLOSED.correct` | **恒为 `str`**：多选 `"A,C"`（键字典序逗号连接）、填空 `accept[0]`；客户端 `split(",")` 后高亮 |
| `STATS.correct_count` | **可选** `int`，缺省时客户端忽略 |
| `STATS.qtype` / `STATS.wrong_answers` | v1.4 **可选**：`qtype` 供老师端按题型切换布局；`wrong_answers` 仅在 `fill` 且发给老师端时出现（最多 20 条错答明细） |
| `STATS.counts/total/submitted` | `counts`/`total` = 选项被选次数，`submitted` = 人数，多选下 `total ≥ submitted` 属正常 |
| `client_ver` | `1.2`（W4 起发送）；服务端不校验版本 |
| `config.questions[].qtype` | **可选**，缺省 `single` |
| `E_INVALID_ANSWER(1007)` 文案 | 去掉「单选」；错误码本身不变 |

三条硬规则（W4 不允许现场改）：

1. `counts` = 选项被选次数；`submitted` = 提交人数；多选下二者不等值。
2. `Q_CLOSED.correct` 永远是 `str`，不得改成数组。
3. 同一 `qid` 的题型在一次课堂内固定；判分只在服务端，`SUBMIT_ACK` 不返回对错。

**错误归因分层（W4 施工口径）**：

| 层 | 检查内容 | 错误码 | 实现位置 |
|----|----------|--------|----------|
| 形状 | 字段缺失 / 类型错 / `multi` 传了 `str` / `str` 传了 `list` / 数组元素不是字符串 | `1009` | `protocol/messages.py`；浏览器桥在转发前同样按 `qtype` 只判类型形状 |
| 语义 | 键不在本题 `keys` 内、多选空列表/超过 4 项/重复键、填空空串或超 40 字 | `1007` | `server/room.py::validate_answer` |
| 状态 | 题目非 LIVE / 已过 deadline / 重复 | `1004` / `1005` | `RoomManager.submit_window` |

> 顺序固定：形状 → 语义 → 状态。同一请求只回第一条失败原因，不得跳层。
> **长度/条数不属于形状层**：`messages.py` 拿不到 `qtype`，若把填空 41 字/空串、多选 5 项当形状错误会误报 `1009`；因此 `str` 长度与数组条数一律放行，由 `room.validate_answer` 统一判 `1007`（浏览器桥同口径，不做本地长度拦截）。


> 字段名说明：题型字段取名为 **`qtype`** 而不是 `type`。消息信封已有 `type`（消息类型判别符），同名会覆盖判别符并让校验器直接报「未知消息类型」——`tests/test_contract_r8.py` 用例 2 固化了这一点。`pending.json` 里的同名字段仍叫 `type`（本地文件无信封，不冲突）。

> 兼容性验证见 `tests/test_contract_r8.py`：缺省字段、未知可选字段、`"A,C"` 与 `list` 形状均不打断当前单选链路。

**R9 客户端本地补交缓存（`pending.json`，不属于线上协议）**

`pending.json` 只存在于客户端本机（模拟学生 `data/sim/<student_id>/`、学生端 `data/student/<student_id>/`），**服务端永不读写**。线上消息类型（23 类，v1.10）、字段、错误码（截至 v1.10 为 1001~1010，v1.11 新增 1011）与 `client_ver` 均不因本节改变。

字段表（`version=1`，W4 不升版本、不改字段名）：

| 字段 | 类型 | 规则 |
|------|------|------|
| `version` | int | 固定 `1`；其他版本视为损坏 → 隔离后丢弃（不迁移） |
| `student_id` | str | 必须与目录名一致，否则视为损坏 |
| `qid` | str | 非空；同一时刻只允许一条（新题覆盖旧题） |
| `type` | str | `single`/`multi`/`fill`；W4 起按题目实际题型写入 |
| `answer` | str \| list[str] | 与协议同构；W4 起多选题写 `list[str]` |
| `state` | str | `draft`（已选未交）/ `sent`（已发 SUBMIT 未收到终态） |
| `nonce` | str | `sent` 时必填；**补交复用同一 nonce**（服务端幂等键是唯一索引，不是 nonce） |
| `created_ts` / `updated_ts` | int | UTC 毫秒 |
| `attempts` | int | 每次补交发送前 +1；`>=3` 时下次 RESYNC 直接放弃（最多发 3 次） |
| `last_error` | int \| null | 最近一次服务端错误码，便于面板归因 |

生命周期：

| 时机 | 动作 | 结果 |
|------|------|------|
| 学生选中答案但未提交（仅 `--submit-policy pending` 的 sim） | `save(state="draft")` | 默认不自动补交，需 `--auto-submit-draft` |
| 点「提交答案」 | `save(state="sent", nonce=…)` 后发送 SUBMIT | 发送失败也保留，供重连补交 |
| 收到 `SUBMIT_ACK` / `SUBMIT_DUP` | `clear()` | 缓存删除 |
| 收到 `ERROR 1004/1005/1007` | `clear()` | 题已收卷/已截止/答案非法，补交无意义 |
| 收到 `ERROR 1001/1002/1003` | `note_error(code)` | 保留缓存，不额外消耗 `attempts` |
| 收到 `Q_CLOSED` | `clear("q_closed")` | 缓存删除 |
| 收到新 `Q_STARTED`（qid 不同） | `clear("new_question")` | 旧题不再补交 |
| 重连后收到 `RESYNC_STATE` | `flush_decision()` 五态 | 见下 |

补交决策（唯一实现 `clients/pending.py: flush_decision`，两端共用）：

| 决策 | 条件 | 客户端动作 |
|------|------|------------|
| `wait` | 无缓存 / `qid` 不匹配 / `draft` 且未开 `--auto-submit-draft` | 什么都不做 |
| `landed` | `RESYNC_STATE.my_submission != null` | 视为已计票，清缓存，不再发 SUBMIT |
| `dead` | `room_state != "ACTIVE"` 或 `deadline_ts == null` | 不补交（等 `Q_CLOSED` 清缓存） |
| `give_up` | `attempts >= 3` | 日志 `PENDING_GIVE_UP`，清缓存 |
| `flush` | 以上皆否且题目仍 LIVE | 抖动 0~300ms 后复用同 nonce 补发一次 SUBMIT |

时序（重连补交）：

```text
客户端进程重启 → JOIN(token) → WELCOME (+ 服务端补发 Q_STARTED)
                       ↘ RESYNC(qid=pending.qid) → RESYNC_STATE
RESYNC_STATE → flush_decision:
  landed  → 回填「已计票」并清缓存
  dead    → 显示「本题已结束」，不补交
  give_up → 日志 PENDING_GIVE_UP 并清缓存
  flush   → sleep(0~300ms) → save(state="sent") → SUBMIT(原 nonce) → ACK/DUP/ERROR
```

> `Q_STARTED` 会重置客户端的 `submitted/selected` 显示；重连时必须先用缓存回填，否则「已交」会被冲成「可作答」（`RESYNC_STATE` 随后纠正）。

**R10 服务端重启恢复（服务端内部行为，协议零变更）**

W5 起服务端启动时会从 SQLite 恢复房间/题目状态、每题计数与全局 `seq`，但**不新增任何消息、字段或错误码**（仍 23 类；截至 v1.10 错误码 1001~1010，v1.11 起为 1001~1011，`client_ver=classlive-1.2`）。

- 权威划分：`config.json` 是内容权威（题干/选项/正确答案/`qtype`/`accept`/时长），DB 是状态权威（`state`/`started_at`/`closed_at`/提交行）。
- `LIVE` 且未过期 → 继续按原 `deadline_ts` 计时并重新挂 timer；已过期 → 置 `CLOSED`，按正常收卷路径回填判分并广播 `Q_CLOSED` / `STATS`（不补发"重新开始"）。
- 房间状态由题目状态重算（有 LIVE→ACTIVE，有 DRAFT→IDLE，否则 CLOSED），不盲信 `rooms.state`。
- 不恢复学生 TCP 会话与 registry；客户端感知与普通断线重连一致：`JOIN` → `WELCOME` → `RESYNC_STATE`，补交仍按 R9 的 `pending.json` 决策。
- 历史孤儿题（DB 有、config 无）不实例化，仅保留在库中供 CSV 导出。

**R11 审计事件与浏览器本地缓存（不属于线上协议）**

- `events` 表的 `kind` 以代码为准，共 10 类：`join` / `q_start` / `q_batch` / `q_close` / `submit` / `submit_dup` / `q_define` / `q_edit` / `q_delete` / `room_new`（另有 `persist_failed` 告警事件，仅在状态落库失败时写入）。它是服务端 SQLite 的内部审计，客户端与浏览器均不可见，**不新增消息类型**；写入为 fire-and-forget，失败只告警，不影响 `SUBMIT_ACK`。复盘/对账查询请按上表这 10 类（外加 `persist_failed`）过滤。
- 浏览器端 `lastq` / `pending` 存于 `localStorage`，仅用于刷新/桥重启后回填题目与补交；桥的上行白名单仍为 `JOIN / SUBMIT / RESYNC / PING`，`room_id` 仍由桥注入。
- 因此本节不改变线协议、错误码或 `client_ver`，客户端库无需升级。

**R12 提交错误码 1004/1005 的精确定义（实现修正）**

原先 `submit_window` 先判「非 `LIVE` → `1004`」再判 `deadline_ts`；但到点定时器会先把题置 `CLOSED`，导致 `1005` 在常态下不可达，晚于截止的提交只能拿到含糊的 `1004`。现判定顺序为：题目非 `LIVE` 时先看 `deadline_ts`——已过截止回 `1005`，否则（未开始 / 人工收卷）回 `1004`；题目仍 `LIVE` 但已过截止仍回 `1005`。不新增字段、消息类型与错误码。

**R13 教师凭证（可选启用，默认不启用）**

`config.json` 新增可选段 `teacher`：

| 键 | 类型 | 说明 |
|----|------|------|
| `teacher.id` | str | 老师端默认账号（`clients/teacher_app.py` 缺省取此值，兜底 `T01`；可用 `--teacher-id` 覆盖） |
| `teacher.token` | str | **非空即启用校验**：`role=teacher` 的 `JOIN.token` 必须与之完全一致，否则服务端回 `1002`（`E_AUTH_FAILED`），不建会话、不发 `WELCOME` |
| `server.allow_insecure_teacher` | bool | 仅当 `teacher.token` 为空时生效。`true` = 允许在**非回环** `host` 上无凭证对外监听（启动时打安全告警）；默认 `false` 时非回环 + 空 token **拒绝启动**。等价于命令行 `--insecure`，仅建议临时演示使用 |

- `teacher.token` 为空（默认）= 行为与 W4 完全一致，旧老师端/演示面板/学生模拟器无需改动，不新增错误码。
- 校验只针对 `role=teacher`；学生 `JOIN` 仍按学号自报（信任局域网，见 README「安全边界」）。
- 启用后老师端与演示面板都从同一 `config.teacher.token` 读取，保证两者都能连上。


---

## 12. 冻结后的修改流程

1. 只能新增**可选字段**（客户端可忽略），且必须在当天站会通告。
2. 禁止改已有字段名、类型、必填性与错误码语义。
3. 任何变更先改本文档「变更日志」，再改代码；代码合并前需至少一人按本文档逐字段复核。
