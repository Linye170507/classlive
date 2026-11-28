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
| `timing.heartbeat_interval_s` | `10` | 客户端 PING 间隔 |
| `timing.suspect_after_s` / `dead_after_s` | `30` / `60` | 连接 SUSPECT / DEAD 阈值 |
| `timing.stats_min_interval_ms` | `60` | 提交风暴下 STATS 合并窗口（首帧立即发、尾帧窗口后补发） |
| `discovery.enabled` / `port` | `false` / `9999` | UDP 局域网发现开关与端口（见 §8） |
| `room.room_id` | `demo-room` | **默认房间**，也是单房间客户端的兼容入口 |
| `room.shuffle_questions` | `false` | **v1.14** 批量发题默认是否按学生随机题序；`Q_BATCH.shuffle` 可单次覆盖 |
| `rooms[]` | `[]` | **v1.13** 额外房间：`[{"room_id":"lab-b","title":"B 班"}]`；运行时也可由教师 `ROOM_CREATE` 创建并持久化 |
| `gateway.*` | 见 §6.9 | **v1.14** TCP 分片网关：`host/port/workers/routes`；默认不启动，仅 `run_sharded.py` 或 `python -m server.gateway` 使用 |
| `storage.path` | `data/classlive.db` | SQLite 路径（相对项目根目录） |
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


---

## 5. 协议与文档

- 协议唯一契约：[docs/protocol.md](docs/protocol.md)（v1.14，帧格式、29 类消息、错误码 1001~1013、四个状态机、幂等与重连、多房间、部分给分/随机题序）。
- 数据库说明：[docs/schema.md](docs/schema.md)（表结构、唯一索引、单写线程模型、对账查询）。
- 实施方案：[../ClassLive_实施方案.md](../ClassLive_实施方案.md)。

---
