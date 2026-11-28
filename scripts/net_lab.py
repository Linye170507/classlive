"""P0-5 网络实验台：握手 RTT、分帧重组、Nagle、吞吐，自动生成实验报告。

不依赖 Wireshark / Npcap，也不要求管理员权限：所有指标都在应用层用
`socket` + `time.perf_counter()` 实测，结果写入 `reports/net_lab.md`。

    python scripts/net_lab.py
    python scripts/net_lab.py --nagle-rounds 500 --report reports/net_lab.md

报告另附 Wireshark / pktmon 抓包命令，用于把「应用层测得的数字」与
「链路层看到的报文」对上（如三次握手、ACK 延迟、Nagle 合并）。
"""

from __future__ import annotations

import argparse
import json
import socket
import statistics
import threading
import time
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
import sys

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from protocol import framing  # noqa: E402


class EchoServer:
    """最简回显服务：每个连接交给 handler；accept 在后台线程。"""

    def __init__(self, handler):
        self._handler = handler
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(8)
        self.port = self._sock.getsockname()[1]
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def __enter__(self) -> "EchoServer":
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except OSError:
                return
            try:
                self._handler(conn)
            except OSError:
                pass
            finally:
                try:
                    conn.close()
                except OSError:
                    pass


def recv_exact(sock: socket.socket, size: int) -> bytes:
    buf = b""
    while len(buf) < size:
        chunk = sock.recv(size - len(buf))
        if not chunk:
            raise ConnectionError("对端关闭")
        buf += chunk
    return buf


def recv_frame(sock: socket.socket) -> dict:
    head = recv_exact(sock, 4)
    (length,) = int.from_bytes(head, "big"),
    body = recv_exact(sock, length - 4)
    msg, _ = framing.decode(head + body)
    return msg


def echo_handler(conn: socket.socket) -> None:
    while True:
        head = conn.recv(4)
        if not head:
            return
        while len(head) < 4:
            more = conn.recv(4 - len(head))
            if not more:
                return
            head += more
        (length,) = int.from_bytes(head, "big"),
        body = recv_exact(conn, length - 4)
        conn.sendall(head + body)


def experiment_handshake(rounds: int = 20) -> dict:
    with EchoServer(lambda conn: None) as server:
        samples = []
        for _ in range(rounds):
            start = time.perf_counter()
            sock = socket.create_connection(("127.0.0.1", server.port), timeout=2.0)
            samples.append((time.perf_counter() - start) * 1000)
            sock.close()
    return {
        "rounds": rounds,
        "min_ms": round(min(samples), 3),
        "avg_ms": round(statistics.mean(samples), 3),
        "p99_ms": round(sorted(samples)[int(len(samples) * 0.99)], 3),
    }


def experiment_framing() -> dict:
    """服务端把一个完整帧拆成 1 字节一片、每片间隔 1ms 发送，客户端按字节流重组。"""
    payload = {"type": "Q_STARTED", "qid": "Q1", "stem": "分帧实验：这一行会被拆成 1 字节发送", "n": 42}
    frame = framing.encode(payload)

    def split_handler(conn: socket.socket) -> None:
        for index in range(len(frame)):
            conn.sendall(frame[index : index + 1])
            if index % 8 == 0:
                time.sleep(0.001)

    with EchoServer(split_handler) as server:
        sock = socket.create_connection(("127.0.0.1", server.port), timeout=3.0)
        buf = b""
        chunks = 0
        deadline = time.monotonic() + 5.0
        decoded = None
        while time.monotonic() < deadline:
            chunk = sock.recv(64)
            if not chunk:
                break
            chunks += 1
            buf += chunk
            try:
                decoded, _ = framing.decode(buf)
                break
            except Exception:
                continue
        sock.close()
    return {
        "frame_bytes": len(frame),
        "recv_chunks": chunks,
        "reassembled": decoded == payload,
        "decoded_qid": (decoded or {}).get("qid"),
    }


def experiment_nagle(rounds: int) -> dict:
    result = {}
    for label, nodelay in (("nodelay_on", True), ("nodelay_off", False)):
        with EchoServer(echo_handler) as server:
            sock = socket.create_connection(("127.0.0.1", server.port), timeout=3.0)
            if nodelay:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            else:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 0)
            samples = []
            for index in range(rounds):
                msg = framing.encode({"type": "PING", "seq": index, "pad": "x" * 24})
                start = time.perf_counter()
                sock.sendall(msg)
                recv_frame(sock)
                samples.append((time.perf_counter() - start) * 1000)
            sock.close()
        result[label] = {
            "avg_ms": round(statistics.mean(samples), 4),
            "p99_ms": round(sorted(samples)[int(len(samples) * 0.99)], 4),
        }
    return result


def experiment_throughput() -> list[dict]:
    rows = []
    with EchoServer(echo_handler) as server:
        for size in (1024, 8192, 65536):
            sock = socket.create_connection(("127.0.0.1", server.port), timeout=5.0)
            msg = framing.encode({"type": "PING", "pad": "x" * (size - 40)})
            rounds = max(20, min(300, 8 * 1024 * 1024 // len(msg)))
            start = time.perf_counter()
            for _ in range(rounds):
                sock.sendall(msg)
                recv_frame(sock)
            elapsed = time.perf_counter() - start
            sock.close()
            total_mb = len(msg) * rounds * 2 / (1024 * 1024)
            rows.append(
                {
                    "payload_kb": round(len(msg) / 1024, 1),
                    "rounds": rounds,
                    "elapsed_s": round(elapsed, 3),
                    "throughput_mb_s": round(total_mb / elapsed, 1),
                    "rtt_avg_ms": round(elapsed / rounds * 1000, 3),
                }
            )
    return rows


def render(report: dict) -> str:
    lines = [
        "# ClassLive 网络实验报告（自动生成）",
        "",
        f"生成时间：{time.strftime('%Y-%m-%d %H:%M:%S')} · 环境：loopback 127.0.0.1",
        "",
        "## 1. TCP 三次握手往返时延",
        "",
        "| 轮次 | min ms | avg ms | p99 ms |",
        "|---|---|---|---|",
        "| {rounds} | {min_ms} | {avg_ms} | {p99_ms} |".format(**report["handshake"]),
        "",
        "`create_connection` 返回时内核已完成三次握手，因此该值近似一次 RTT。",
        "",
        "## 2. 字节流分帧与半包重组",
        "",
        "| 帧字节数 | recv 次数 | 重组成功 | 解码 qid |",
        "|---|---|---|---|",
        "| {frame_bytes} | {recv_chunks} | {reassembled} | {decoded_qid} |".format(**report["framing"]),
        "",
        "服务端逐字节（每 8 字节 sleep 1ms）发送，客户端把多次 `recv` 拼进缓冲区后",
        "按 4 字节长度前缀切帧。这证明**消息边界必须由应用层协议定义**，不能依赖单次 recv。",
        "",
        "## 3. Nagle 与 TCP_NODELAY",
        "",
        "| 设置 | avg ms | p99 ms |",
        "|---|---|---|",
        "| TCP_NODELAY=1 | {on_avg} | {on_p99} |".format(
            on_avg=report["nagle"]["nodelay_on"]["avg_ms"],
            on_p99=report["nagle"]["nodelay_on"]["p99_ms"],
        ),
        "| TCP_NODELAY=0 | {off_avg} | {off_p99} |".format(
            off_avg=report["nagle"]["nodelay_off"]["avg_ms"],
            off_p99=report["nagle"]["nodelay_off"]["p99_ms"],
        ),
        "",
        "回环链路没有真实 RTT，Nagle 的「等待 ACK」效应不明显；在真实局域网/跨机场景",
        "应重新测量，才能看到小包合并与延迟 ACK 的叠加。",
        "",
        "## 4. 吞吐与消息大小",
        "",
        "| 帧大小 KB | 轮次 | 耗时 s | 吞吐 MB/s | 平均 RTT ms |",
        "|---|---|---|---|---|",
    ]
    for row in report["throughput"]:
        lines.append(
            "| {payload_kb} | {rounds} | {elapsed_s} | {throughput_mb_s} | {rtt_avg_ms} |".format(**row)
        )
    lines += [
        "",
        "回显路径同时包含发送与接收，因此「吞吐」按双向字节数计算。",
        "",
        "## 5. 与抓包工具对照（可选）",
        "",
        "应用层数字只能说明「多快」，要证明「为什么」，建议同时抓包：",
        "",
        "```powershell",
        "# 方式 A：Wireshark 过滤 loopback（Windows 需 Npcap 勾选 Loopback）",
        "#   tcp.port == 9000",
        "",
        "# 方式 B：Windows 内置 pktmon（管理员 PowerShell）",
        "pktmon start --capture --pkt-size 128 --comp nics",
        "# 复现一次发题 + 提交后：",
        "pktmon stop",
        "pktmon etl2pcap PktMon.etl -o classlive.pcapng",
        "```",
        "",
        "对照观察点：",
        "1. 三次握手：SYN / SYN,ACK / ACK 各一帧；",
        "2. 帧边界：一个 4 字节长度前缀 + JSON 体是否落在同一个 TCP 段，取决于 Nagle 与发送时机；",
        "3. 延迟 ACK：对端是否把 ACK 与下一段数据捎带（40ms 级延迟的来源）；",
        "4. 四次挥手：FIN/ACK 与 `Connection.close()` 的时序。",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ClassLive 网络实验台")
    parser.add_argument("--nagle-rounds", type=int, default=200)
    parser.add_argument("--report", default="reports/net_lab.md")
    parser.add_argument("--json", default="reports/net_lab.json")
    args = parser.parse_args(argv)

    report = {
        "handshake": experiment_handshake(),
        "framing": experiment_framing(),
        "nagle": experiment_nagle(args.nagle_rounds),
        "throughput": experiment_throughput(),
    }
    md_path = Path(args.report)
    if not md_path.is_absolute():
        md_path = ROOT / md_path
    md_path.parent.mkdir(parents=True, exist_ok=True)
    md_path.write_text(render(report), encoding="utf-8")
    json_path = Path(args.json)
    if not json_path.is_absolute():
        json_path = ROOT / json_path
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(render(report))
    print(f"\n报告已写入 {md_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
