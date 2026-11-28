"""A2 验收脚本：N 条连接的稳定性采样（对应总方案 6.2）。

用法：
    # 对一个已在运行的服务端采样（线程数不可见，只统计本地存活连接）
    python scripts/load_conn.py --count 30 --duration-s 600 --ping-s 10

    # 进程内模式：自起服务端，可直接采样 conn_thread_count
    python scripts/load_conn.py --inproc --count 30 --duration-s 60 --kill 10 --kill-wait-s 60

验收口径：
- 30 连接运行期间，`conn_threads` 恒等于存活连接数；
- `--kill 10` 后，被硬断的 10 条连接由服务端心跳扫描兜底，
  `conn_threads` 在 `--kill-wait-s`（默认 60s）内回落 10。
"""

from __future__ import annotations

import argparse
import random
import socket
import sys
import threading
import time
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from protocol import framing, messages  # noqa: E402
from protocol.errors import IncompleteFrame, ProtocolError  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


class RawConn:
    """最简裸连接：只做 JOIN / PING，用于压连接数而不是压业务。"""

    def __init__(self, host: str, port: int, room_id: str, student_id: str, token: str):
        self.host = host
        self.port = port
        self.room_id = room_id
        self.student_id = student_id
        self.token = token
        self.sock: socket.socket | None = None
        self.session_id = ""
        self._buf = b""

    def connect(self, timeout: float = 3.0) -> bool:
        try:
            self.sock = socket.create_connection((self.host, self.port), timeout=timeout)
            self.sock.settimeout(timeout)
        except OSError as exc:
            print(f"  [FAIL] {self.student_id} 连接失败: {exc}")
            return False
        return True

    def join(self) -> bool:
        ok = self.send(
            messages.make(
                messages.JOIN,
                self.room_id,
                student_id=self.student_id,
                nickname=self.student_id,
                role=messages.ROLE_STUDENT,
                client_ver="load_conn-1.0",
                token=self.token,
            )
        )
        if not ok:
            return False
        msg = self.read_one(timeout=3.0)
        if msg is None or msg.get("type") != messages.WELCOME:
            return False
        self.session_id = msg.get("session_id", "")
        return True

    def send(self, msg: dict) -> bool:
        if self.sock is None:
            return False
        try:
            self.sock.sendall(framing.encode(msg))
            return True
        except (OSError, ProtocolError):
            self.close()
            return False

    def ping(self) -> bool:
        return self.send(messages.make(messages.PING, self.room_id))

    def read_one(self, timeout: float = 1.0) -> dict | None:
        if self.sock is None:
            return None
        self.sock.settimeout(timeout)
        try:
            while True:
                try:
                    msg, self._buf = framing.decode(self._buf)
                    return msg
                except IncompleteFrame:
                    chunk = self.sock.recv(8192)
                    if not chunk:
                        self.close()
                        return None
                    self._buf += chunk
                except ProtocolError:
                    self.close()
                    return None
        except (OSError, socket.timeout):
            return None

    def close(self) -> None:
        if self.sock is None:
            return
        try:
            self.sock.close()
        except OSError:
            pass
        self.sock = None

    @property
    def alive(self) -> bool:
        return self.sock is not None


def _stamp() -> str:
    return time.strftime("%H:%M:%S")


def _sample_remote(conns: list[RawConn], label: str) -> None:
    alive = sum(1 for c in conns if c.alive)
    print(f"[{_stamp()}] {label}: alive={alive}/{len(conns)}")


def _sample_inproc(server, conns: list[RawConn], label: str) -> None:
    alive = sum(1 for c in conns if c.alive)
    print(
        f"[{_stamp()}] {label}: alive={alive}/{len(conns)} "
        f"conn_threads={server.conn_thread_count}"
    )


def run(
    host: str,
    port: int,
    room_id: str,
    count: int,
    duration_s: float,
    ping_s: float,
    kill: int,
    kill_wait_s: float,
    server=None,
) -> int:
    tag = f"load{int(time.time())}"
    conns: list[RawConn] = []
    for index in range(count):
        conn = RawConn(host, port, room_id, f"{tag}-{index:02d}", f"token-{tag}-{index:02d}")
        if conn.connect() and conn.join():
            conns.append(conn)
        else:
            conn.close()

    joined = len(conns)
    print(f"JOIN 成功: {joined}/{count}")
    if joined != count:
        print("警告：部分连接未能 JOIN，后续采样以实际数量为准")

    if server is not None:
        def sample(conn_list: list[RawConn], label: str) -> None:
            _sample_inproc(server, conn_list, label)
    else:
        sample = _sample_remote
    killed = False
    deadline = time.monotonic() + duration_s
    try:
        while True:
            now = time.monotonic()
            if not killed and kill > 0 and now >= deadline - duration_s / 2:
                targets = random.sample(conns, min(kill, len(conns)))
                for conn in targets:
                    conn.close()
                killed = True
                print(f"[{_stamp()}] 硬断 {len(targets)} 条连接（模拟进程被杀，service 侧需靠扫描兜底）")
                sample(conns, "after-kill")
                print(f"等待 {kill_wait_s:.0f}s 让心跳扫描回收...")
                time.sleep(kill_wait_s)
                sample(conns, "after-wait")
                # 剩余连接补发一次 PING，确认仍可用
            if now >= deadline:
                break

            for conn in conns:
                if conn.alive:
                    conn.ping()
            sample(conns, "sampling")
            time.sleep(max(1.0, ping_s))

        sample(conns, "final")
        if killed:
            if server is not None:
                left = sum(1 for c in conns if c.alive)
                print(f"最终 conn_threads={server.conn_thread_count}，存活连接={left}")
            else:
                print("提示：远端模式无法读取 conn_thread_count，如需线程数请用 --inproc")
        return 0
    finally:
        for conn in conns:
            conn.close()


def start_inproc(config_path: Path):
    from server.main import ClassLiveServer, load_config

    config = load_config(config_path)
    server_cfg = dict(config.get("server", {}))
    server_cfg["port"] = 0
    config["server"] = server_cfg
    server = ClassLiveServer(config)
    thread = threading.Thread(target=server.serve_forever, name="load-conn-server", daemon=True)
    thread.start()

    for _ in range(100):
        if server._sock is not None:
            break
        time.sleep(0.05)
    if server._sock is None:
        raise RuntimeError("进程内服务端未能在 5s 内监听")
    return server, server._sock.getsockname()[1], thread


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="连接稳定性采样脚本（A2）")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--room", default="demo-room")
    parser.add_argument("--count", type=int, default=30)
    parser.add_argument("--duration-s", type=float, default=600.0, help="总采样时长，默认 10 分钟")
    parser.add_argument("--ping-s", type=float, default=10.0)
    parser.add_argument("--kill", type=int, default=0, help="在中途硬断的连接数")
    parser.add_argument("--kill-wait-s", type=float, default=60.0)
    parser.add_argument("--inproc", action="store_true", help="进程内自起服务端，可采样 conn_thread_count")
    parser.add_argument("--config", default=str(ROOT / "config.json"))
    args = parser.parse_args(argv)

    server = None
    try:
        if args.inproc:
            server, port, _ = start_inproc(Path(args.config))
            print(f"进程内服务端已监听 127.0.0.1:{port}")
        else:
            port = args.port
            print(f"连接既有服务端 {args.host}:{port}")

        return run(
            args.host,
            port,
            args.room,
            args.count,
            args.duration_s,
            args.ping_s,
            args.kill,
            args.kill_wait_s,
            server=server,
        )
    except KeyboardInterrupt:
        print("收到 Ctrl+C，退出")
        return 0
    except Exception:
        traceback.print_exc()
        return 1
    finally:
        if server is not None:
            server.shutdown()


if __name__ == "__main__":
    sys.exit(main())
