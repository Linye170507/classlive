"""P1-1 对照压测：线程模型（每连接一线程） vs selectors 单线程 reactor。

每个 (mode, N) 组合都在**独立子进程**里跑，避免两套服务端共享同一进程的 RSS 与线程数：

    python scripts/load_reactor.py --conns 100,300,600
    python scripts/load_reactor.py --worker reactor 300 --json out.json   # 内部使用

测量项：
- 建连耗时、JOIN→WELCOME 耗时；
- 并发 SUBMIT 的 ACK P50 / P99；
- 服务端线程数（线程版 = conn_thread_count+N 个后台线程；reactor = 1 个事件循环）；
- 进程 RSS（含压测客户端的 socket，两种模式同口径）与提交阶段 CPU 时间。
"""

from __future__ import annotations

import argparse
import ctypes
import gc
import json
import os
import select
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from protocol import framing, messages  # noqa: E402
from server.main import ClassLiveServer  # noqa: E402
from server.reactor import ReactorServer  # noqa: E402

ROOM = "bench-room"


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def rss_mb() -> float:
    """Windows 工作集 / Linux VmRSS；拿不到就返回 0。"""
    try:
        if os.name == "nt":
            class Counters(ctypes.Structure):
                _fields_ = [
                    ("cb", ctypes.c_ulong),
                    ("PageFaultCount", ctypes.c_ulong),
                    ("PeakWorkingSetSize", ctypes.c_size_t),
                    ("WorkingSetSize", ctypes.c_size_t),
                    ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                    ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                    ("PagefileUsage", ctypes.c_size_t),
                    ("PeakPagefileUsage", ctypes.c_size_t),
                ]

            counters = Counters()
            counters.cb = ctypes.sizeof(Counters)
            func = ctypes.windll.psapi.GetProcessMemoryInfo
            func.argtypes = [ctypes.c_void_p, ctypes.POINTER(Counters), ctypes.c_ulong]
            func.restype = ctypes.c_int
            handle = ctypes.windll.kernel32.GetCurrentProcess()
            if not func(handle, ctypes.byref(counters), counters.cb):
                return 0.0
            return counters.WorkingSetSize / (1024 * 1024)
        with open("/proc/self/status", encoding="utf-8") as fp:
            for line in fp:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024
    except Exception:
        return 0.0
    return 0.0


def make_config(n: int, port: int, db_path: Path) -> dict:
    return {
        "server": {
            "host": "127.0.0.1",
            "port": port,
            "backlog": 256,
            "max_pending_auth": n + 50,
            "max_connections": n + 50,
        },
        "timing": {"heartbeat_interval_s": 10, "heartbeat_scan_interval_s": 1.0},
        "room": {"room_id": ROOM, "title": "reactor benchmark"},
        "storage": {"path": str(db_path)},
        "questions": [
            {
                "qid": "Q1",
                "stem": "基准题",
                "options": ["A", "B", "C", "D"],
                "correct": "A",
                "duration_s": 300,
            }
        ],
    }


class Conn:
    def __init__(self, sock: socket.socket):
        self.sock = sock
        self.buf = b""
        self.sent_at = 0.0
        self.acked = False


def join_msg(student_id: str, role: str) -> dict:
    return messages.make(
        messages.JOIN,
        ROOM,
        student_id=student_id,
        nickname=student_id,
        role=role,
        token=f"tok-{student_id}",
        client_ver="bench",
    )


def send(conn: Conn, msg: dict) -> None:
    conn.sock.sendall(framing.encode(msg))


def drain(conns: list[Conn], want: str, timeout: float) -> list[tuple[Conn, dict]]:
    """读所有连接直到 collected >= len(conns) 条目标消息或超时。"""
    deadline = time.monotonic() + timeout
    got: list[tuple[Conn, dict]] = []
    pending = {id(c) for c in conns}
    while pending and time.monotonic() < deadline:
        readable, _, _ = select.select([c.sock for c in conns], [], [], 0.2)
        for sock in readable:
            conn = next(c for c in conns if c.sock is sock)
            try:
                chunk = sock.recv(65536)
            except OSError:
                chunk = b""
            if not chunk:
                pending.discard(id(conn))
                continue
            conn.buf += chunk
            while True:
                try:
                    msg, conn.buf = framing.decode(conn.buf)
                except Exception:
                    break
                if msg.get("type") == want:
                    got.append((conn, msg))
                    pending.discard(id(conn))
                    break
                if msg.get("type") == messages.ERROR:
                    pending.discard(id(conn))
                    break
    return got


def run_one(mode: str, n: int) -> dict:
    tmp = tempfile.TemporaryDirectory()
    db_path = Path(tmp.name) / "bench.db"
    port = free_port()
    config = make_config(n, port, db_path)
    core = ClassLiveServer(config)
    background = 4  # accept/main + heartbeat + timer + stats
    if mode == "reactor":
        server = ReactorServer(core)
        server.bind()
        port = core.port
        server.start_background()
        server_threads = 3  # reactor 事件循环 + heartbeat + timer（+stats 合并）
    else:
        thread = threading.Thread(target=core.serve_forever, daemon=True)
        thread.start()
        for _ in range(100):
            if core._sock is not None and core._sock.fileno() != -1:
                break
            time.sleep(0.02)
        port = core._sock.getsockname()[1]
        server_threads = background

    conns: list[Conn] = []
    try:
        t0 = time.perf_counter()
        for index in range(n):
            sock = socket.create_connection(("127.0.0.1", port), timeout=5.0)
            sock.setblocking(False)
            conns.append(Conn(sock))
        connect_s = time.perf_counter() - t0

        t1 = time.perf_counter()
        for index, conn in enumerate(conns):
            send(conn, join_msg(f"S{index:04d}", messages.ROLE_STUDENT))
        drain(conns, messages.WELCOME, timeout=15.0)
        join_s = time.perf_counter() - t1

        teacher = Conn(socket.create_connection(("127.0.0.1", port), timeout=5.0))
        teacher.sock.setblocking(False)
        send(teacher, join_msg("T-bench", messages.ROLE_TEACHER))
        drain([teacher], messages.WELCOME, timeout=5.0)
        send(teacher, messages.make(messages.Q_START, ROOM, qid="Q1"))
        drain(conns, messages.Q_STARTED, timeout=15.0)

        cpu0 = time.process_time()
        t2 = time.perf_counter()
        for conn in conns:
            conn.sent_at = time.perf_counter()
            send(
                conn,
                messages.make(
                    messages.SUBMIT,
                    ROOM,
                    qid="Q1",
                    answer="A",
                    nonce=f"n-{id(conn)}",
                    local_ts=messages.now_ts(),
                ),
            )
        got = drain(conns, messages.SUBMIT_ACK, timeout=30.0)
        submit_s = time.perf_counter() - t2
        cpu_ms = (time.process_time() - cpu0) * 1000
        latencies = sorted(
            (time.perf_counter() - conn.sent_at) * 1000
            for conn, _ in got
            if conn.sent_at
        )
        stats = {
            "mode": mode,
            "conns": n,
            "connect_s": round(connect_s, 3),
            "join_s": round(join_s, 3),
            "ack_count": len(got),
            "all_ack_s": round(submit_s, 3),
            "p50_ms": round(statistics.median(latencies), 2) if latencies else None,
            "p99_ms": round(latencies[min(len(latencies) - 1, int(len(latencies) * 0.99))], 2)
            if latencies
            else None,
            "server_threads": (core.conn_thread_count + 4) if mode != "reactor" else server_threads,
            "rss_mb": round(rss_mb(), 1),
            "cpu_ms": round(cpu_ms, 1),
            "db_rows": core.store.count_submissions(ROOM, "Q1"),
        }
        return stats
    finally:
        for conn in conns:
            try:
                conn.sock.close()
            except OSError:
                pass
        if mode == "reactor":
            server.stop()
        else:
            core.shutdown()
        gc.collect()
        tmp.cleanup()


def render_markdown(rows: list[dict]) -> str:
    lines = [
        "# 线程模型 vs selectors reactor 对照压测",
        "",
        "| 模式 | 连接数 | 建连 s | JOIN s | ACK 数 | P50 ms | P99 ms | 服务端线程 | 进程 RSS MB | 提交 CPU ms | DB 行数 |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for row in rows:
        lines.append(
            "| {mode} | {conns} | {connect_s} | {join_s} | {ack_count} | {p50_ms} | {p99_ms} | "
            "{server_threads} | {rss_mb} | {cpu_ms} | {db_rows} |".format(**row)
        )
    lines += [
        "",
        "判读：",
        "- 线程版的服务端线程数随连接数线性增长（N 条连接 → N 个连接线程）；reactor 恒定为 1 个事件循环 + 后台服务。",
        "- 两种模式的 ACK P99 都应在百毫秒级；差异主要来自线程调度与上下文切换，而不是业务逻辑。",
        "- RSS 含同一进程内的 N 个客户端 socket，两种模式同口径，差值可近似看作服务端连接开销。",
        "- 压测客户端用 select 管理全部连接；Windows 的 FD_SETSIZE=512，故单进程上限约 500 连接。",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="线程模型 vs reactor 对照压测")
    # Windows 的 select() 单次最多 512 个 socket（FD_SETSIZE），单进程压测客户端上限取 500。
    # Linux 上可自行调到 1000+；两套服务端的对照口径不受影响。
    parser.add_argument("--conns", default="100,300,500")
    parser.add_argument("--modes", default="thread,reactor")
    parser.add_argument("--out", default="reports/reactor_vs_threads.md")
    parser.add_argument("--json", default="reports/reactor_vs_threads.json")
    parser.add_argument("--worker", choices=["thread", "reactor"], help=argparse.SUPPRESS)
    parser.add_argument("--n", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--worker-json", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)

    if args.worker:
        result = run_one(args.worker, args.n)
        if args.worker_json:
            Path(args.worker_json).write_text(json.dumps(result, ensure_ascii=False), encoding="utf-8")
        else:
            print(json.dumps(result, ensure_ascii=False))
        return 0

    counts = [int(item) for item in args.conns.split(",") if item.strip()]
    modes = [item.strip() for item in args.modes.split(",") if item.strip()]
    rows: list[dict] = []
    for n in counts:
        for mode in modes:
            with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fp:
                tmp_json = fp.name
            try:
                subprocess.run(
                    [
                        sys.executable,
                        str(Path(__file__).resolve()),
                        "--worker",
                        mode,
                        "--n",
                        str(n),
                        "--worker-json",
                        tmp_json,
                    ],
                    check=True,
                    cwd=str(ROOT),
                )
                rows.append(json.loads(Path(tmp_json).read_text(encoding="utf-8")))
            finally:
                try:
                    os.unlink(tmp_json)
                except OSError:
                    pass

    out = Path(args.out)
    if not out.is_absolute():
        out = ROOT / out
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render_markdown(rows), encoding="utf-8")
    json_path = Path(args.json)
    if not json_path.is_absolute():
        json_path = ROOT / json_path
    json_path.write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")
    print(render_markdown(rows))
    print(f"\n报告已写入 {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
