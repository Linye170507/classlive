"""单学生长驻 CLI（C3）：供演示面板用 `subprocess.Popen` 管理。

用法：
    python -m clients.sim_student --id sim07 --answer random --submit-policy signal
    python -m clients.sim_student --id sim18 --submit-after 6 --state-dir data/sim/sim18
    python -m clients.sim_student --id sim07 --hold-s 5          # 到时自动退出（冒烟用）

设计要点：
- 逻辑全部在 `clients/sim_worker.SimStudent`，本文件只做参数装配与退出码；
- 输出写 `--log-file`，避免 20 个控制台窗口把屏幕刷满（不传则打到 stdout）；
- 进程杀掉后再用同一 `--state-dir` 启动，会复用 `token.json` 认领旧 session（R5）；
- 被面板 terminate 时无需清理：`token.json` 与 `status.json` 都已原子写。
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if __package__ in (None, ""):  # 允许 python clients/sim_student.py 直接运行
    sys.path.insert(0, str(PROJECT_ROOT))

from clients.sim_worker import DEFAULT_CONTROL, SimStudent  # noqa: E402

DEFAULT_CONFIG = PROJECT_ROOT / "config.json"


def _load_defaults(config_path: Path) -> tuple[str, int, str]:
    try:
        with open(config_path, encoding="utf-8") as fp:
            config = json.load(fp)
    except (OSError, json.JSONDecodeError):
        return "127.0.0.1", 9000, "demo-room"
    server = config.get("server", {})
    room = config.get("room", {})
    return (
        server.get("host", "127.0.0.1"),
        int(server.get("port", 9000)),
        room.get("room_id", "demo-room"),
    )


def main(argv: list[str] | None = None) -> int:
    default_host, default_port, default_room = _load_defaults(DEFAULT_CONFIG)

    parser = argparse.ArgumentParser(description="ClassLive 单学生长驻模拟器")
    parser.add_argument("--id", dest="student_id", required=True, help="学号，如 sim07")
    parser.add_argument("--host", default=default_host, help="服务端地址")
    parser.add_argument("--port", type=int, default=default_port, help="服务端端口")
    parser.add_argument("--room", default=default_room, help="房间标识")
    parser.add_argument(
        "--answer", default="random", help="固定答案：A（单选）/ A,C（多选）/ 文本（填空）；或 random"
    )
    parser.add_argument(
        "--submit-policy",
        default="signal",
        choices=["auto", "signal", "pending", "none"],
        help="auto=收到题目即交/延迟交；signal=等 control.json；pending=落盘 draft 不提交；none=从不上交",
    )
    parser.add_argument("--submit-after", type=float, default=0.0, help="auto 策略下延迟提交秒数")
    parser.add_argument(
        "--auto-submit-draft",
        action="store_true",
        help="重连后自动补交 pending 的 draft（演示口径，默认关闭）",
    )
    parser.add_argument("--heartbeat-s", type=float, default=10.0, help="PING 间隔（秒）")
    parser.add_argument("--hold-s", type=float, default=None, help="保持在线秒数（不传=永久）")
    parser.add_argument("--state-dir", default=None, help="状态目录，默认 data/sim/<id>")
    parser.add_argument("--control-file", default=str(DEFAULT_CONTROL), help="面板控制文件路径")
    parser.add_argument("--log-file", default=None, help="日志文件路径（不传则打印到 stdout）")
    parser.add_argument("--nickname", default=None, help="显示名，默认 模拟学生<id>")
    parser.add_argument("--verbose", action="store_true", help="打印每条服务端消息")
    args = parser.parse_args(argv)

    state_dir = Path(args.state_dir) if args.state_dir else PROJECT_ROOT / "data" / "sim" / args.student_id

    student = SimStudent(
        args.student_id,
        args.host,
        args.port,
        args.room,
        answer=args.answer,
        submit_policy=args.submit_policy,
        submit_after=args.submit_after,
        heartbeat_s=args.heartbeat_s,
        hold_s=args.hold_s,
        state_dir=state_dir,
        control_path=Path(args.control_file),
        nickname=args.nickname,
        log_file=Path(args.log_file) if args.log_file else None,
        auto_submit_draft=args.auto_submit_draft,
        verbose=args.verbose,
    )

    try:
        result = student.run()
    finally:
        student.close()

    if not result["ok"]:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
