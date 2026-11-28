"""UDP 局域网发现客户端：发广播、收集应答、按 room_id 去重。

    python -m clients.discover
    python -m clients.discover --port 9999 --timeout 2.0
"""

from __future__ import annotations

import argparse
import json
import socket
import time

from server.discovery import DEFAULT_UDP_PORT, MAGIC


def discover(port: int = DEFAULT_UDP_PORT, timeout: float = 1.5) -> list[dict]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    sock.settimeout(0.3)
    found: dict[str, dict] = {}
    targets = [("255.255.255.255", port), ("127.0.0.1", port)]
    deadline = time.monotonic() + timeout
    for target in targets:
        try:
            sock.sendto(MAGIC, target)
        except OSError:
            pass
    while time.monotonic() < deadline:
        try:
            data, addr = sock.recvfrom(4096)
        except socket.timeout:
            continue
        except OSError:
            break
        try:
            payload = json.loads(data.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
        room_id = str(payload.get("room_id") or "")
        if room_id:
            payload["_from"] = addr[0]
            found[room_id] = payload
    sock.close()
    return list(found.values())


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="发现局域网内的 ClassLive 服务端")
    parser.add_argument("--port", type=int, default=DEFAULT_UDP_PORT)
    parser.add_argument("--timeout", type=float, default=1.5)
    args = parser.parse_args(argv)
    rooms = discover(args.port, args.timeout)
    if not rooms:
        print("未发现服务端（检查 UDP 端口是否被防火墙拦截，或服务端 discovery.enabled）")
        return 1
    print(f"{'房间':<16} {'标题':<28} {'地址':<20} 端口")
    for room in rooms:
        print(
            f"{room.get('room_id',''):<16} {room.get('title',''):<28} "
            f"{room.get('_from',''):<20} {room.get('port','')}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
