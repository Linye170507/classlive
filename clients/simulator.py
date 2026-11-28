"""多进程模拟学生：每个进程一条独立 TCP 连接、独立 JOIN、独立心跳。

第 1 周（W1）验收命令保持不变：
    python -m clients.simulator --count 20 --hold-s 30
    仍输出 `JOIN 成功: 20/20（用时 …s）`、退出码 0

第 2 周（W2）起，进程内部逻辑统一复用 `clients/sim_worker.SimStudent`：
本文件只负责"spawn N 个进程 + 启动栅栏 + 汇总结果"，避免与单进程 CLI 出现两套实现。
模拟进程默认 `submit_policy="none"`（只 JOIN 不提交），与 W1 行为一致；
需要"可提交 / 可单杀 / 可重启"时请用 `clients/sim_student.py`（供演示面板管理）。

说明：
- Windows 的 multiprocessing 使用 spawn，子进程会重新导入本模块，因此入口有 __main__ 保护；
- 父进程用 mp.Event 做启动栅栏，让 20 个子进程尽量同时发出 JOIN；
- 子进程把 JOIN 结果放进 mp.Queue，父进程汇总后以退出码表示成功与否（0=全部成功）。
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import queue
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = PROJECT_ROOT / "config.json"

if __package__ in (None, ""):  # 允许 python clients/simulator.py 直接运行
    sys.path.insert(0, str(PROJECT_ROOT))

from clients.sim_worker import SimStudent  # noqa: E402


def student_process(
    index: int,
    host: str,
    port: int,
    room_id: str,
    heartbeat_s: float,
    hold_s: float,
    start_event,
    result_queue,
    verbose: bool = False,
) -> None:
    """子进程主体：等栅栏 → JOIN → 保持在线（定时 PING）→ 到时退出。"""
    student_id = f"sim{index:02d}"
    reported: list[bool] = []

    def report(ok: bool, detail: str) -> None:
        if reported:
            return
        reported.append(True)
        result_queue.put((index, ok, detail))

    start_event.wait(timeout=10.0)

    student = SimStudent(
        student_id,
        host,
        port,
        room_id,
        submit_policy="none",
        heartbeat_s=heartbeat_s,
        hold_s=hold_s,
        verbose=verbose,
        on_join=lambda session_id: report(True, session_id),
    )
    # O-4：先初始化 result，run() 抛非预期异常时也能把失败原因回传父进程，
    # 而不是在 finally 之后引用未定义变量（UnboundLocalError 会掩盖根因）。
    result = {"ok": False, "detail": "模拟学生未返回结果"}
    try:
        result = student.run()
    except Exception as exc:  # noqa: BLE001 - 子进程必须把异常转成可读失败原因
        result = {"ok": False, "detail": f"模拟学生异常：{type(exc).__name__}: {exc}"}
    finally:
        student.close()

    if not reported:
        report(result["ok"], result["detail"])


def _load_defaults(config_path: Path) -> tuple[str, int, str]:
    with open(config_path, encoding="utf-8") as fp:
        config = json.load(fp)
    server = config.get("server", {})
    room = config.get("room", {})
    return (
        server.get("host", "127.0.0.1"),
        int(server.get("port", 9000)),
        room.get("room_id", "demo-room"),
    )


def main(argv: list[str] | None = None) -> int:
    default_host, default_port, default_room = _load_defaults(DEFAULT_CONFIG)

    parser = argparse.ArgumentParser(description="ClassLive 多进程模拟学生")
    parser.add_argument("--host", default=default_host, help="服务端地址")
    parser.add_argument("--port", type=int, default=default_port, help="服务端端口")
    parser.add_argument("--room", default=default_room, help="房间标识")
    parser.add_argument("--count", type=int, default=20, help="模拟学生进程数（默认 20）")
    parser.add_argument("--hold-s", type=float, default=30.0, help="每个进程保持在线的秒数")
    parser.add_argument("--heartbeat-s", type=float, default=10.0, help="PING 间隔（秒）")
    parser.add_argument("--verbose", action="store_true", help="打印每个进程收到的事件")
    args = parser.parse_args(argv)

    if args.count < 1:
        parser.error("--count 必须 >= 1")

    ctx = mp.get_context("spawn")
    start_event = ctx.Event()
    result_queue = ctx.Queue()
    processes = [
        ctx.Process(
            target=student_process,
            args=(
                index,
                args.host,
                args.port,
                args.room,
                args.heartbeat_s,
                args.hold_s,
                start_event,
                result_queue,
                args.verbose,
            ),
            name=f"sim-{index:02d}",
        )
        for index in range(1, args.count + 1)
    ]

    print(
        f"启动 {len(processes)} 个模拟学生进程 -> {args.host}:{args.port} room={args.room}",
        flush=True,
    )
    started_at = time.monotonic()
    for process in processes:
        process.start()
    time.sleep(0.3)
    start_event.set()

    results: dict[int, tuple[bool, str]] = {}
    collect_deadline = started_at + args.hold_s + 15.0
    try:
        while len(results) < len(processes) and time.monotonic() < collect_deadline:
            try:
                index, ok, detail = result_queue.get(timeout=0.5)
            except queue.Empty:
                if all(not process.is_alive() for process in processes):
                    break
                continue
            results[index] = (ok, detail)
    except KeyboardInterrupt:
        print("收到中断，正在结束模拟进程...", flush=True)
        start_event.set()
        for process in processes:
            if process.is_alive():
                process.terminate()
        return 130

    for process in processes:
        process.join(timeout=2.0)
        if process.is_alive():
            process.terminate()
            process.join(timeout=1.0)

    ok_count = sum(1 for ok, _ in results.values() if ok)
    failures = [(index, detail) for index, (ok, detail) in results.items() if not ok]
    elapsed = time.monotonic() - started_at
    print(f"JOIN 成功: {ok_count}/{len(processes)}（用时 {elapsed:.1f}s）", flush=True)
    for index, detail in sorted(failures):
        print(f"  sim{index:02d} 失败: {detail}", flush=True)
    if ok_count != len(processes):
        print("提示：请先启动服务端 python -m server.main", flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
