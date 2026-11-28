"""P1-2 UDP 实验：人为丢包 + 乱序，观察「无连接、不可靠、可能乱序」的三件事。

    python scripts/udp_lab.py --count 1000 --loss 0.10 --reorder 0.10
    python scripts/udp_lab.py --count 1000 --loss 0 --reorder 0

输出 `reports/udp_lab.md` / `.json`：发送/接收/丢失率、乱序数、重复数、RTT 分位。
"""

from __future__ import annotations

import argparse
import json
import random
import socket
import statistics
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class UDPEchoServer:
    def __init__(self, loss: float, reorder: float):
        self.loss = max(0.0, min(1.0, loss))
        self.reorder = max(0.0, min(1.0, reorder))
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(("127.0.0.1", 0))
        self.sock.settimeout(0.5)
        self.port = self.sock.getsockname()[1]
        self._stop = threading.Event()
        self._stash: tuple[bytes, tuple] | None = None
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        try:
            self.sock.close()
        except OSError:
            pass

    def _loop(self):
        while not self._stop.is_set():
            try:
                data, addr = self.sock.recvfrom(4096)
            except socket.timeout:
                continue
            except OSError:
                return
            if self.loss and random.random() < self.loss:
                continue
            if self.reorder and self._stash is None and random.random() < self.reorder:
                self._stash = (data, addr)
                continue
            try:
                self.sock.sendto(data, addr)
                if self._stash is not None:
                    stale, stale_addr = self._stash
                    self._stash = None
                    self.sock.sendto(stale, stale_addr)
            except OSError:
                return


def run(count: int, loss: float, reorder: float) -> dict:
    with UDPEchoServer(loss, reorder) as server:
        client = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        client.settimeout(0.1)
        sent_at: dict[int, float] = {}
        for seq in range(count):
            payload = f"seq={seq};ts={time.perf_counter()}".encode("ascii")
            sent_at[seq] = time.perf_counter()
            client.sendto(payload, ("127.0.0.1", server.port))
            if seq % 50 == 0:
                time.sleep(0.002)

        received: dict[int, float] = {}
        duplicates = 0
        last_seq = -1
        out_of_order = 0
        deadline = time.monotonic() + 1.5
        while time.monotonic() < deadline:
            try:
                data, _ = client.recvfrom(4096)
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                text = data.decode("ascii")
                seq = int(text.split(";", 1)[0].split("=", 1)[1])
            except (UnicodeDecodeError, ValueError):
                continue
            if seq in received:
                duplicates += 1
                continue
            if seq < last_seq:
                out_of_order += 1
            last_seq = max(last_seq, seq)
            received[seq] = (time.perf_counter() - sent_at.get(seq, time.perf_counter())) * 1000
        client.close()

    rtts = sorted(received.values())
    return {
        "count": count,
        "injected_loss": loss,
        "injected_reorder": reorder,
        "received": len(received),
        "lost": count - len(received),
        "loss_rate": round((count - len(received)) / count, 4) if count else 0,
        "duplicates": duplicates,
        "out_of_order": out_of_order,
        "rtt_p50_ms": round(statistics.median(rtts), 3) if rtts else None,
        "rtt_p99_ms": round(rtts[min(len(rtts) - 1, int(len(rtts) * 0.99))], 3) if rtts else None,
    }


def render(rows: list[dict]) -> str:
    lines = [
        "# UDP 无连接 / 丢包 / 乱序实验",
        "",
        "| 发送 | 注入丢包 | 注入乱序 | 收到 | 丢失率 | 重复 | 乱序 | RTT P50 ms | RTT P99 ms |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for row in rows:
        lines.append(
            "| {count} | {injected_loss} | {injected_reorder} | {received} | {loss_rate} | "
            "{duplicates} | {out_of_order} | {rtt_p50_ms} | {rtt_p99_ms} |".format(**row)
        )
    lines += [
        "",
        "判读：",
        "- UDP 没有握手、没有重传：注入多少丢包，应用层就少收多少，**必须由业务自己决定是否重发**。",
        "- 服务端故意「压一包再发下一包」，接收端就会看到 seq 倒退，即乱序；TCP 会把乱序重排后再交给应用层。",
        "- 因此 ClassLive 的答题提交走 TCP：宁可多一点握手/重传开销，也不要让「答案丢失」变成静默失败。",
        "- 发现类流量（UDP 广播）可以丢：客户端多播几轮、按 room_id 去重即可。",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="UDP 丢包/乱序实验")
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--loss", type=float, default=0.10)
    parser.add_argument("--reorder", type=float, default=0.10)
    parser.add_argument("--report", default="reports/udp_lab.md")
    parser.add_argument("--json", default="reports/udp_lab.json")
    args = parser.parse_args(argv)

    rows = [
        run(args.count, 0.0, 0.0),
        run(args.count, args.loss, args.reorder),
    ]
    md = Path(args.report)
    if not md.is_absolute():
        md = ROOT / md
    md.parent.mkdir(parents=True, exist_ok=True)
    text = render(rows)
    md.write_text(text, encoding="utf-8")
    js = Path(args.json)
    if not js.is_absolute():
        js = ROOT / js
    js.write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")
    print(text)
    print(f"\n报告已写入 {md}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
