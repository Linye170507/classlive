# ClassLive · 课堂实时答题系统

纯标准库（`socket` / `threading` / `sqlite3` / `tkinter` / `multiprocessing`）实现的课堂答题系统：老师发题，学生实时收到，服务端以内存计数与 SQLite 唯一索引保证「同一学号同一题只计一次」。

---

## 1. 环境要求

| 项 | 要求 |
|----|------|
| Python | 3.10+（开发环境 3.14.5；测评环境 3.13.14 亦可运行服务端/桥/CSV） |
| 第三方依赖 | **无**，见 `cache/requirements.txt` |
| 图形界面 | 桌面客户端需要 Tkinter（随 Python 安装）；**无 `tkinter` 的环境仍可运行服务端、浏览器桥、模拟器与 CSV 导出** |
| 操作系统 | Windows 10/11（演示环境）；Linux/macOS 可运行客户端与服务端 |

> Windows 无 bash 时，请使用 PowerShell 命令；`scripts/*.sh` 为跨平台交付物，Windows 下请用 `scripts/demo_windows.ps1`。

---

## 2. 快速开始（Windows PowerShell）

```powershell
cd classlive

# 终端 1：服务端（控制台标题会变成 ClassLive Server）
python -m server.main

# 终端 2：老师端大屏
python -m clients.teacher_app

# 终端 3：学生端
python -m clients.student_app

# 终端 4：20 个模拟学生进程，保持在线 30 秒
python -m clients.simulator --count 20 --hold-s 30
```

一键启动三窗口并平铺：

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo_windows.ps1
# 同时拉起 20 个模拟学生：
powershell -ExecutionPolicy Bypass -File scripts\demo_windows.ps1 -Simulators 20
```

W2 四窗口演示（服务端 / 老师端 / 控制面板 / 学生端），20 个模拟学生由面板按钮拉起：

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo_w2.ps1
```

### Linux / macOS

```bash
cd classlive
scripts/run_server.sh
scripts/run_teacher.sh
scripts/run_student.sh
scripts/run_simulator.sh --count 20 --hold-s 30
scripts/demo_layout.sh     # 需要 xdotool
```

| 脚本 | 作用 |
|------|------|
| `scripts/run_server.sh` | 启动服务端 |
| `scripts/run_teacher.sh` | 启动老师端 |
| `scripts/run_student.sh` | 启动学生端 |
| `scripts/run_simulator.sh` | 启动模拟学生（默认 20 个） |
| `scripts/demo_layout.sh` | Linux/macOS 三窗口平铺 |
| `scripts/demo_layout.py` | Windows 窗口平铺（三窗口或四窗口，按窗口标题移动） |
| `scripts/demo_windows.ps1` | Windows 一键启动 + 平铺（W1） |
| `scripts/demo_w2.ps1` | Windows 四窗口演示启动（W2） |
| `scripts/demo_w3.ps1` | Windows 四窗口演示启动（W3，含断线补交演示顺序） |
| `scripts/load_conn.py` | 并发建连压测（校验 20 进程 3 秒内连上） |
| `scripts/fuzz_frames.py` | 帧层畸形输入模糊测试（LEN/VER/JSON） |

---

## 3. 目录结构

```text
classlive/
├── config.json              # 端口、心跳、题目、数据库路径
├── cache/requirements.txt   # 仅标准库声明
├── protocol/                # 帧编解码、消息构造/校验、错误码
├── server/                  # accept、连接线程、会话、房间、统计、SQLite、定时器
├── clients/                 # 老师端、学生端、共用网络层、多进程模拟器
├── demo/                    # 演示控制面板（W2/W3）
├── tests/                   # 帧编解码 / 状态机 / 幂等
├── docs/                    # protocol.md（A 维护）、schema.md（B 维护）
├── scripts/                 # 启动与窗口平铺脚本
└── data/                    # 运行期生成的 classlive.db（不提交）
```

---

## 4. 配置（`config.json`）

| 键 | 默认 | 说明 |
|----|------|------|
| `server.host` / `server.port` | `127.0.0.1` / `9000` | 监听地址与端口 |
| （帧上限） | 64 KB | **协议常量**，定义在 `protocol/framing.py:MAX_FRAME_BYTES`，不通过 `config.json` 配置 |
| `server.max_connections` | `512` | 认证后总连接上限（超出直接拒绝，保护「每连接一线程」模型） |
| `server.max_room_students` | `200` | **每房间**在线学生配额，`0` 表示不限制；超出回 `1013` |
| `server.max_rooms` | `50` | **v1.24** 房间总数上限，`0` 表示不限制；只拦新建（回 `1013`），重启恢复不受影响 |
| `student.code` | `""` | **v1.24** 可选课堂口令。非空时学生 `JOIN` 必须带对 `code`（桌面端 `--code` 或本配置，浏览器端由桥代填），否则回 `1002`。这是**粗粒度门禁**，不是逐人身份认证 |
| `timing.heartbeat_interval_s` | `10` | 客户端 PING 间隔 |
| `timing.suspect_after_s` / `dead_after_s` | `30` / `60` | 连接 SUSPECT / DEAD 阈值 |
| `timing.stats_min_interval_ms` | `60` | 提交风暴下 STATS 合并窗口（首帧立即发、尾帧窗口后补发） |
| `discovery.enabled` / `port` | `false` / `9999` | UDP 局域网发现开关与端口（见 §8） |
| `room.room_id` | `demo-room` | **默认房间**，也是单房间客户端的兼容入口 |
| `room.shuffle_questions` | `false` | **v1.14** 批量发题默认是否按学生随机题序；`Q_BATCH.shuffle` 可单次覆盖 |
| `rooms[]` | `[]` | **v1.13** 额外房间：`[{"room_id":"lab-b","title":"B 班"}]`；运行时也可由教师 `ROOM_CREATE` 创建并持久化 |
| `gateway.*` | 见 §6.9 | **v1.14** TCP 分片网关：`host/port/workers/routes`；默认不启动，仅 `run_sharded.py` 或 `python -m server.gateway` 使用 |
| `storage.path` | `data/classlive.db` | SQLite 路径（相对项目根目录） |
| `chat.enabled` | `true` | **v1.23** 是否开启课堂聊天；关闭后相关消息一律回 `1009` |
| `chat.student_can_broadcast` | `true` | **v1.23** 学生能否在课堂频道发言（关闭后学生只能私聊老师） |
| `chat.mute_during_live` | `true` | **v1.23** 答题进行中暂停学生频道发言（私聊与教师发言不受影响） |
| `chat.max_chars` | `500` | **v1.23** 单条正文上限（字符数）；校验口径与客户端一致。**取值 1~500**：500 是协议层硬上限，配置调大不会生效（启动日志给 WARNING 并按 500 生效），只支持调小 |
| `chat.single_teacher_per_room` | `true` | **v1.23** 一个房间同时只允许一位老师在线（同号重连/接管不受影响） |
| `chat.extra_teacher_ids` | `["T02"]` | **v1.25** 演示观测台白名单：`demo/control_panel.py` 以 `T02` 加入，保留发题/收卷等演示能力（不占主讲名额、不挡真老师），但**不能发言/禁言，也收不到学生私聊** |
| `chat.room_buffer` / `chat.dm_buffer` | `200` / `100` | **v1.24** 内存历史缓冲条数（频道 / 每条私聊线程）；DB 仍保留全量，供重启恢复与导出 |
| `questions[]` | 5 道（Q1~Q3 单选、Q4 多选、Q5 填空） | `qid/stem/options/correct/duration_s` + 可选 `qtype`（`single/multi/fill`，缺省 `single`），题目预置，不做在线建题 |

> 修改端口后，客户端也需要带同样的 `--port`（老师端/学生端/模拟器均支持）。

### 4.1 多房间（v1.13）

- **默认房间**：`config.room`，所有旧命令（不带 `--room`）继续进入这里，行为与单房间版本一致。
- **预置额外房间**：`config.rooms[]`；**运行时建房间**：老师在页面或脚本里发 `ROOM_CREATE`，房间行落 `rooms` 表，服务端重启后自动恢复。
- **隔离边界**：每个房间独立持有题目状态机、`STATS` 聚合、会话表与截止定时器；`student_id` 只在本房间唯一，同一学号可同时出现在 A/B 两个房间且互不顶号。
- **关闭房间**：`ROOM_CLOSE` 把数据归档为 `<room_id>@archive-...` 后移除。v1.19 起**内置房间（含默认房间）也可以删除**，删除会写 `room_tombstones`，重启不会被 config 重新建出来；删光后服务端进入「零房间」状态，教师端提示新建房间。有 `LIVE` 题时先收卷（回 `1003`）。
- **配额**：`server.max_room_students` 按房间计（教师不计入），超出回 `1013 E_ROOM_FULL`，客户端应提示换教室而不是重试。
- **浏览器入口**：学生 `/?room=lab-b`，老师 `/teacher?room=lab-b`；省略 `room` 参数时学生沿用本地会话文件里的上次房间，老师回到 `localStorage` 里记录的**上次房间**（桌面端记在 `data/teacher_state.json`）。
- **发现广播**：UDP 发现仍只通告默认房间（多房间索引留待前端网关阶段）。

```powershell
# 先在 config.rooms 里加入 lab-b（或让默认房间的老师发 ROOM_CREATE 创建）
python -m clients.teacher_app --room demo-room
python -m clients.teacher_app --room lab-b
python -m clients.student_app --room lab-b
```

### 4.2 聊天（v1.23）

- **两种通道**：`scope=room` 是课堂频道（全班可见），`scope=private` 是师生一对一。
- **两条硬规则**：私聊只投给目标会话（服务端定向发送，绝不走 `_broadcast`）；禁言与答题锁定只作用于频道，**私聊始终可用**（v1.25 修复了界面把私聊一起禁用的问题）。
- **私聊前提**：本房间必须有在线主讲老师，且观测台不算收件人；否则回 `1015`、不落库、客户端显示「未送达」。
- **禁言**：教师端可「全员禁言」或对单个学生禁言，服务端校验并广播 `CHAT_STATE`；状态落库，重启后仍生效。
- **一位老师**：`single_teacher_per_room=true` 时同房间第二位老师会被 `1010` 拒绝；`extra_teacher_ids`（默认 `["T02"]`）放行演示控制面板，但它**不能发言/禁言、收不到学生私聊**（发题/收卷等演示能力保留）。
- **答题中**：`chat.mute_during_live=true` 时 `LIVE` 期间学生频道只读（防传答案），教师与私聊不受影响。
- **落库与归档**：`chat_messages` 随房间 `ROOM_CLOSE` 一起归档到 `<room_id>@archive-*`，不产生孤儿数据。
- **界面**：学生端底部抽屉；教师端是**独立窗口**，主窗口（通常投影给全班）只显示未读数，避免私聊被投出去。
- **浏览器端**：学生 `scope=private` 的 `to` 由桥强制清空，服务端再按「学生只能发给老师」兜底；教师私聊上下行均不进入学生广播路径。
- **多标签页（v1.26）**：同一浏览器的不同标签页按**不同学生**计数，便于一台机器演示多人；同一标签页刷新仍复用原会话，不会重复计数。教师端聊天窗口对每个学生会话单独一条会话线。


---

## 5. 协议与文档

- 协议唯一契约：[docs/protocol.md](docs/protocol.md)（v1.25，帧格式、35 类消息、错误码 1001~1015、四个状态机、幂等与重连、多房间、部分给分/随机题序、聊天）。
- 数据库说明：[docs/schema.md](docs/schema.md)（表结构、唯一索引、单写线程模型、对账查询）。
- 实施方案：[../ClassLive_实施方案.md](../ClassLive_实施方案.md)。

---

## 6. 安全边界

> 这一节是协议文档 R13「学生学号自报（信任局域网）」的展开；部署到教室前请先读完。

| 风险 | 现状 | 防护手段 |
|------|------|----------|
| 冒充教师发题/收卷/删房 | 默认无凭证 | 设 `teacher.token`（非空即启用，教师端与桥都从同一配置读取）。**非回环 `host` + 空 token 会拒绝启动**，确需演示加 `--insecure` |
| 学生冒用他人学号 | 学号自报，服务端只在**接管在线会话**时校验 token | 设 `student.code` 课堂口令（v1.24）：挡住没有 `config.json` 的第三方客户端；**同班同学互相冒名仍需名单制**，本仓库未实现 |
| 局域网窃听 | 明文 TCP / WS，无 TLS | 只在受信教室网段运行；跨网段请套 VPN/SSH 隧道，不要在公网直接暴露端口 |
| 浏览器端越权 | 桥对上行做白名单 + **重新构造**消息（不原样透传） | 学生 `JOIN` 的学号由桥的 cookie 会话决定，页面无法自选他人学号；教师页需 `teacher.token` |
| 聊天内容泄露 | 私聊服务端定向投递，永不进广播；教师端聊天是独立窗口 | 不要在投影机上展开教师端聊天窗口；日志只记元数据不记正文 |
| 数据库被删/被改 | SQLite 单文件 | `data/` 目录随项目走，注意备份；本服务不提供远程管理接口 |

**不要做的事**：把 `server.host` 改成 `0.0.0.0` 且留空 `teacher.token`；把 `teacher.token` 写进学生端可见的文件；在公网直接暴露 9000/9500 端口。

> 启用 `student.code` 后，`demo/` 下的模拟器（`clients/simulator.py`、`clients/sim_student.py`）不会携带口令，会被 `1002` 拒绝；
> 课堂演示请保持 `student.code` 为空，或在演示前临时关闭该开关。

---

## 7. 验证与重置

```powershell
cd classlive

# 全量测试（帧编解码 / 状态机 / 幂等 / 多房间 / 聊天 / 浏览器桥）
python -m unittest discover -s tests

# 只跑聊天相关（服务端语义 + 桥的定向投递）
python -m unittest tests.test_chat tests.test_bridge_ws.ChatBridgeTest

# 重置演示数据（题库与房间回到 config.json 的初始状态；会删除历史记录）
Remove-Item data\classlive.db -ErrorAction SilentlyContinue
```

**默认房间被删除后无法从「快速开始」进入**：`ROOM_CLOSE` 会把房间写进 `room_tombstones`，重启不再复活。启动日志会打印 `DEFAULT_ROOM_DELETED` 并列出可用房间。三种恢复方式：

1. 教师端打开后会自动进入「房间大厅」，从列表进入现存房间，或点「新建房间」；
2. 命令行显式指定：`python -m clients.teacher_app --room room-2`；
3. 确需恢复原默认房间：先停服务端，再执行下面的 SQL，然后重启：
   ```powershell
   python -c "import sqlite3;c=sqlite3.connect('data/classlive.db');c.execute(\"delete from room_tombstones where room_id='demo-room'\");c.commit()"
   ```

---

## 8. 部署说明（局域网教室）

1. 教师机：`python -m server.main`，再把 `server.host` 改成教师机的内网 IP（如 `192.168.1.10`），**必须先设 `teacher.token`**。
2. 防火墙放行服务端端口（默认 9000）；如需浏览器端，再放行桥端口（默认 9500）。
3. 学生机：`python -m clients.student_app --host 192.168.1.10`（或改 `config.json` 的 `server.host`）。
4. 浏览器端：学生 `http://192.168.1.10:9500/`，教师 `http://192.168.1.10:9500/teacher`（需口令）。
5. 建议每节课后 `ROOM_CLOSE` 归档旧房间；`server.max_rooms` 默认 50，超过后新建会被拒绝（`1013`）。

---
