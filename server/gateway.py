"""TCP 前置网关：按 JOIN 的 room_id 把连接转发到对应 worker。

用途（v1.14，默认不启用）：
- 单机起多个 `server.main` 进程（各自独立 SQLite），用网关统一暴露一个端口；
- 网关只解析**首帧**（客户端发送的 JOIN）取 `room_id`，之后双向透明搬运字节，
  不参与鉴权/计分/广播，业务逻辑仍在 worker 内；
- 路由优先级：`gateway.routes[room_id]` 显式映射 > 健康 worker 上按
  `crc32(room_id) % N` 稳定分配；同一房间始终落到同一 worker，避免会话分裂；
- 后台每 `health_interval_s` 探测一次 worker，失败标记不健康；新连接优先跳过不健康
  worker。已建立连接不迁移（worker 重启后由客户端重连自然回到新 worker）。

运行：
    python -m server.gateway --config config.json
    python scripts/run_sharded.py --workers 3
"""

from __future__ import annotations

import argparse
import json
import logging
import socket
import threading
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from protocol import framing, messages
from protocol.errors import IncompleteFrame, ProtocolError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = PROJECT_ROOT / "config.json"

FIRST_FRAME_TIMEOUT_S = 10.0
RECV_CHUNK = 8192

log = logging.getLogger("classlive.gateway")


@dataclass(frozen=True)
class Worker:
    host: str
    port: int

    @property
    def endpoint(self) -> str:
        return f"{self.host}:{self.port}"

    @classmethod
    def parse(cls, value) -> "Worker":
        """接受 `"host:port"` 或 `{"host": ..., "port": ...}`。"""
        if isinstance(value, dict):
            host = str(value.get("host") or "127.0.0.1")
            port = int(value.get("port") or 0)
        else:
            text = str(value or "").strip()
            if ":" not in text:
                raise ValueError(f"worker 地址必须形如 host:port：{value!r}")
            host, _, port_text = text.rpartition(":")
            host = host.strip("[]") or "127.0.0.1"
            port = int(port_text)
        if not 1 <= port <= 65535:
            raise ValueError(f"worker 端口非法：{value!r}")
        return cls(host=host, port=port)


class Gateway:
    def __init__(
        self,
        host: str,
        port: int,
        workers: Iterable[Worker],
        routes: dict[str, Worker] | None = None,
        *,
        backlog: int = 128,
        connect_timeout: float = 1.5,
        health_interval_s: float = 5.0,
    ):
        self.host = host
        self.port = int(port)
        self.workers = list(workers)
        if not self.workers:
            raise ValueError("网关至少需要一个 worker")
        self.routes = dict(routes or {})
        self.backlog = int(backlog)
        self.connect_timeout = float(connect_timeout)
        self.health_interval_s = max(0.5, float(health_interval_s))

        self._healthy: dict[Worker, bool] = {worker: True for worker in self.workers}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._sock: socket.socket | None = None
        self._threads: set[threading.Thread] = set()

    # ------------------------------------------------------------------ life cycle
    def serve_forever(self) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            self._sock.bind((self.host, self.port))
            self._sock.listen(self.backlog)
        except OSError:
            self._sock.close()
            self._sock = None
            raise
        self.port = int(self._sock.getsockname()[1])
        self._sock.settimeout(1.0)
        threading.Thread(target=self._health_loop, name="gateway-health", daemon=True).start()
        log.info(
            "Gateway listening on %s:%s workers=%s routes=%d",
            self.host,
            self.port,
            ",".join(worker.endpoint for worker in self.workers),
            len(self.routes),
        )
        try:
            while not self._stop.is_set():
                try:
                    client, addr = self._sock.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                thread = threading.Thread(
                    target=self._handle_client,
                    args=(client, addr),
                    name=f"gateway-{addr[1]}",
                    daemon=True,
                )
                with self._lock:
                    self._threads.add(thread)
                thread.start()
        finally:
            self.shutdown()

    def shutdown(self) -> None:
        self._stop.set()
        sock, self._sock = self._sock, None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        with self._lock:
            threads = list(self._threads)
        for thread in threads:
            thread.join(timeout=0.5)
        log.info("Gateway stopped")

    # ------------------------------------------------------------------ routing
    def candidates(self, room_id: str) -> list[Worker]:
        """按「显式路由 → 健康 worker 哈希 → 其余 worker」给出尝试顺序。"""
        ordered: list[Worker] = []
        routed = self.routes.get(room_id)
        if routed is not None:
            ordered.append(routed)
        else:
            healthy = [worker for worker in self.workers if self._healthy.get(worker, True)]
            pool = healthy or list(self.workers)
            index = zlib.crc32(room_id.encode("utf-8")) % len(pool)
            ordered.extend(pool[index:] + pool[:index])
        for worker in self.workers:
            if worker not in ordered:
                ordered.append(worker)
        return ordered

    def _connect_worker(self, room_id: str) -> socket.socket | None:
        for worker in self.candidates(room_id):
            try:
                sock = socket.create_connection(
                    (worker.host, worker.port), timeout=self.connect_timeout
                )
            except OSError as exc:
                self._healthy[worker] = False
                log.warning("worker 不可达 %s（room=%s）：%s", worker.endpoint, room_id, exc)
                continue
            self._healthy[worker] = True
            log.info("ROUTE room=%s -> %s", room_id, worker.endpoint)
            return sock
        return None

    # ------------------------------------------------------------------ per connection
    def _handle_client(self, client: socket.socket, addr) -> None:
        upstream: socket.socket | None = None
        try:
            raw, room_id = self._read_first_frame(client)
            if not room_id:
                log.warning("网关拒绝连接 %s:%s：首帧缺少 room_id", addr[0], addr[1])
                return
            upstream = self._connect_worker(room_id)
            if upstream is None:
                log.error("网关无可用 worker room=%s client=%s:%s", room_id, addr[0], addr[1])
                return
            if raw:
                upstream.sendall(raw)
            client.settimeout(None)
            upstream.settimeout(None)
            thread = threading.Thread(
                target=self._pump,
                args=(upstream, client, room_id),
                name=f"gateway-down-{addr[1]}",
                daemon=True,
            )
            with self._lock:
                self._threads.add(thread)
            thread.start()
            self._pump(client, upstream, room_id)
        except (OSError, ProtocolError) as exc:
            log.info("网关连接结束 %s:%s：%s", addr[0], addr[1], exc)
        finally:
            self._close(client)
            if upstream is not None:
                self._close(upstream)
            with self._lock:
                self._threads.discard(threading.current_thread())

    def _read_first_frame(self, client: socket.socket) -> tuple[bytes, str]:
        """读够首帧即返回；`raw` 含首帧及本次已读到的后续字节，整段转发给 worker。"""
        client.settimeout(FIRST_FRAME_TIMEOUT_S)
        buf = b""
        while not self._stop.is_set():
            chunk = client.recv(RECV_CHUNK)
            if not chunk:
                raise ConnectionError("客户端在首帧前断开")
            buf += chunk
            try:
                msg, rest = framing.decode(buf)
            except IncompleteFrame:
                continue
            except ProtocolError as exc:
                log.warning("首帧非法：%s", exc)
                raise
            room_id = str(msg.get("room_id") or "")
            if msg.get("type") != messages.JOIN:
                log.warning("首帧不是 JOIN（type=%s），仍按 room_id 转发", msg.get("type"))
            # 保留首帧原始字节：worker 需要自己完成 JOIN 鉴权与回包。
            consumed = len(buf) - len(rest)
            return buf[:consumed] + rest, room_id
        return b"", ""

    def _pump(self, src: socket.socket, dst: socket.socket, room_id: str) -> None:
        try:
            while not self._stop.is_set():
                data = src.recv(RECV_CHUNK)
                if not data:
                    break
                dst.sendall(data)
        except OSError:
            pass
        finally:
            self._close(src)
            self._close(dst)
            log.debug("PUMP closed room=%s", room_id)

    @staticmethod
    def _close(sock: socket.socket) -> None:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            sock.close()
        except OSError:
            pass

    # ------------------------------------------------------------------ health
    def _health_loop(self) -> None:
        while not self._stop.wait(self.health_interval_s):
            for worker in self.workers:
                healthy = self._probe(worker)
                previous = self._healthy.get(worker, True)
                self._healthy[worker] = healthy
                if previous != healthy:
                    log.warning(
                        "worker 健康状态变化 %s -> %s",
                        worker.endpoint,
                        "UP" if healthy else "DOWN",
                    )

    def _probe(self, worker: Worker) -> bool:
        try:
            sock = socket.create_connection(
                (worker.host, worker.port), timeout=min(1.0, self.connect_timeout)
            )
        except OSError:
            return False
        try:
            sock.close()
        except OSError:
            pass
        return True


def load_gateway_config(path: str | Path) -> Gateway:
    with open(path, encoding="utf-8") as fp:
        config = json.load(fp)
    gw = config.get("gateway") or {}
    workers = [Worker.parse(item) for item in (gw.get("workers") or [])]
    routes = {
        str(room_id): Worker.parse(target)
        for room_id, target in (gw.get("routes") or {}).items()
    }
    return Gateway(
        str(gw.get("host") or "127.0.0.1"),
        int(gw.get("port") or 9500),
        workers,
        routes,
        backlog=int(gw.get("backlog") or 128),
        connect_timeout=float(gw.get("connect_timeout_s") or 1.5),
        health_interval_s=float(gw.get("health_interval_s") or 5.0),
    )


def _parse_workers(text: str) -> list[Worker]:
    return [Worker.parse(part.strip()) for part in text.split(",") if part.strip()]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ClassLive TCP 前置网关")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG), help="配置文件路径")
    parser.add_argument("--host", default="", help="覆盖监听地址")
    parser.add_argument("--port", type=int, default=0, help="覆盖监听端口")
    parser.add_argument("--workers", default="", help="逗号分隔的 host:port 列表")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    try:
        gateway = load_gateway_config(args.config)
        if args.host:
            gateway.host = args.host
        if args.port:
            gateway.port = args.port
        if args.workers:
            gateway.workers = _parse_workers(args.workers)
            gateway._healthy = {worker: True for worker in gateway.workers}
    except (OSError, ValueError, json.JSONDecodeError) as exc:
        log.error("网关配置错误：%s", exc)
        return 1
    try:
        gateway.serve_forever()
    except KeyboardInterrupt:
        log.info("收到 Ctrl+C，准备退出")
    except OSError as exc:
        log.error("网关监听失败：%s", exc)
        return 1
    finally:
        gateway.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
