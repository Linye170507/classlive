"""P1-2 UDP 局域网发现：广播「谁在开课」，不建立连接、不保证送达。

请求：`CLASSLIVE_DISCOVER_V1`
应答：UTF-8 JSON `{"room_id","title","host","port","ts"}`

UDP 是无连接、不可靠的：广播可能丢、可能重复、也可能乱序。因此客户端应
「发一轮 + 等 1~2 秒 + 按 room_id 去重」，而不是假设一次请求必有一次应答。
"""

from __future__ import annotations

import json
import logging
import socket
import threading
import time

log = logging.getLogger("classlive.discovery")

MAGIC = b"CLASSLIVE_DISCOVER_V1"
DEFAULT_UDP_PORT = 9999


class DiscoveryResponder:
    def __init__(
        self,
        room_id: str,
        title: str,
        tcp_port: int,
        *,
        udp_port: int = DEFAULT_UDP_PORT,
        bind_host: str = "0.0.0.0",
    ):
        self.room_id = room_id
        self.title = title
        self.tcp_port = int(tcp_port)
        self.udp_port = int(udp_port)
        self.bind_host = bind_host
        self._sock: socket.socket | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> bool:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind((self.bind_host, self.udp_port))
        except OSError as exc:
            log.warning("UDP 发现端口 %s 绑定失败：%s", self.udp_port, exc)
            sock.close()
            return False
        sock.settimeout(0.5)
        self._sock = sock
        self._thread = threading.Thread(target=self._loop, name="udp-discovery", daemon=True)
        self._thread.start()
        log.info("UDP 发现已启动 udp=%s room=%s", self.udp_port, self.room_id)
        return True

    def _loop(self) -> None:
        assert self._sock is not None
        while not self._stop.is_set():
            try:
                data, addr = self._sock.recvfrom(2048)
            except socket.timeout:
                continue
            except OSError:
                return
            if not data.strip().startswith(MAGIC):
                continue
            payload = json.dumps(
                {
                    "room_id": self.room_id,
                    "title": self.title,
                    "host": addr[0],
                    "port": self.tcp_port,
                    "ts": int(time.time() * 1000),
                },
                ensure_ascii=False,
            ).encode("utf-8")
            try:
                self._sock.sendto(payload, addr)
            except OSError:
                pass

    def stop(self) -> None:
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
        if self._thread is not None:
            self._thread.join(timeout=1.0)
            self._thread = None
