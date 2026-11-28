"""启动 N 个 ClassLive worker + 一个 TCP 网关（v1.14 分片演示）。

每个 worker 使用**独立 SQLite 文件**，避免多进程同时写同一个库触发锁竞争；
网关按 `room_id` 稳定路由（见 `server/gateway.py`），对外只暴露一个端口。

用法：
    python scripts/run_sharded.py --workers 3
    python scripts/run_sharded.py --workers 3 --base-port 9101 --gateway-port 9600

客户端（老师端/学生端/模拟器/浏览器桥）连网关端口即可，无需知道 worker：
    python -m clients.teacher_app --port 9500
    python -m clients.student_app --port 9500
    python -m web.bridge --port 8080 --server-port 9500

注意：运行时 `ROOM_CREATE` 创建的新房间只存在于当前 worker。若要让整个网段稳定
访问这些房间，请在 `config.json` 的 `gateway.routes` 显式写 `room_id -> host:port`，
或只用 `config.rooms[]` 预置房间。
"""

from __future__ import annotations

import argparse
import copy
import json
import logging
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from server.gateway import Gateway, Worker  # noqa: E402

log = logging.getLogger("classlive.shards")


def build_worker_config(base: dict, index: int, port: int, db_path: Path) -> dict:
    config = copy.deepcopy(base)
    server = dict(config.get("server") or {})
    server["host"] = "127.0.0.1"
    server["port"] = port
    config["server"] = server
    storage = dict(config.get("storage") or {})
    storage["path"] = str(db_path)
    config["storage"] = storage
    # 多个 worker 同机会抢同一个 UDP 发现端口，分片模式下关闭发现。
    discovery = dict(config.get("discovery") or {})
    discovery["enabled"] = False
    config["discovery"] = discovery
    return config


def wait_port(host: str, port: int, timeout_s: float, proc: subprocess.Popen) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            return False
        try:
            sock = socket.create_connection((host, port), timeout=0.3)
        except OSError:
            time.sleep(0.15)
            continue
        sock.close()
        return True
    return False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ClassLive 多进程分片 + TCP 网关")
    parser.add_argument("--config", default=str(ROOT / "config.json"))
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--base-port", type=int, default=9001)
    parser.add_argument("--gateway-host", default="127.0.0.1")
    parser.add_argument("--gateway-port", type=int, default=9500)
    parser.add_argument("--shard-dir", default=str(ROOT / "data" / "shards"))
    parser.add_argument("--ready-timeout", type=float, default=20.0)
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    if args.workers < 1:
        log.error("--workers 至少为 1")
        return 1

    with open(args.config, encoding="utf-8") as fp:
        base_config = json.load(fp)
    shard_dir = Path(args.shard_dir)
    if not shard_dir.is_absolute():
        shard_dir = ROOT / shard_dir
    shard_dir.mkdir(parents=True, exist_ok=True)

    processes: list[subprocess.Popen] = []
    workers: list[Worker] = []
    try:
        for index in range(args.workers):
            port = args.base_port + index
            db_path = shard_dir / f"worker-{index}.db"
            config = build_worker_config(base_config, index, port, db_path)
            config_path = shard_dir / f"worker-{index}.json"
            config_path.write_text(
                json.dumps(config, ensure_ascii=False, indent=2), encoding="utf-8"
            )
            proc = subprocess.Popen(
                [sys.executable, "-m", "server.main", "--config", str(config_path)],
                cwd=str(ROOT),
            )
            processes.append(proc)
            worker = Worker("127.0.0.1", port)
            workers.append(worker)
            if not wait_port(worker.host, worker.port, args.ready_timeout, proc):
                log.error("worker %s 未在 %.1fs 内就绪，停止启动", worker.endpoint, args.ready_timeout)
                return 1
            log.info("worker 就绪 %s db=%s", worker.endpoint, db_path)

        gateway = Gateway(args.gateway_host, args.gateway_port, workers)
        log.info(
            "网关端口 %s，客户端请连接 %s:%s（Ctrl+C 同时停止 worker）",
            args.gateway_port,
            args.gateway_host,
            args.gateway_port,
        )
        gateway.serve_forever()
        return 0
    except KeyboardInterrupt:
        log.info("收到 Ctrl+C，停止分片进程")
        return 0
    except OSError as exc:
        log.error("启动失败：%s", exc)
        return 1
    finally:
        for proc in processes:
            if proc.poll() is None:
                proc.terminate()
        for proc in processes:
            try:
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                proc.kill()
        log.info("已停止 %d 个 worker", len(processes))


if __name__ == "__main__":
    raise SystemExit(main())
