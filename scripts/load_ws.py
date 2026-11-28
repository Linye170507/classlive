"""A3：40 浏览器 WebSocket 压测（W5 方案 §2.2）。

与 `load_100.py` 同口径的五阶段，但客户端走**浏览器真实路径**：
    GET / 取 sid → GET /ws 握手 → JOIN → 等 Q_STARTED → Barrier 对齐 SUBMIT → 收 ACK
因此被测链路包含「桥的 HTTP/WS 线程 + sid 会话 + 每会话一条 TCP + 服务端判定」，
而不是直接压 TCP。

要点：
- 客户端帧必须掩码（`web/ws.py` 的 `encode_frame` 是服务端帧，这里自带 `client_frame`，
  不改生产代码）；解码服务端帧则允许不掩码。
- `--inproc` 进程内自起服务端 + 桥，临时库不污染 `data/classlive.db`，可读 DB 行数与线程数。
- 指标：connect_s / join_s / ack P50/P99 / acked / dup / errors_by_code /
  healthz browsers / db_rows / threads_after_60s。

用法：
    python scripts/load_ws.py --inproc --browsers 40 --report reports/load_ws.json
"""

from __future__ import annotations

import argparse
import base64
import json
import math
import os
import socket
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from clients.net_client import NetClient  # noqa: E402
from protocol import messages  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


# --------------------------------------------------------------------------- 帧
def client_frame(payload: bytes, opcode: int = 0x1) -> bytes:
    """编**客户端**帧：FIN=1、必带 4 字节随机掩码（服务端 `decode_frame` 强制要求）。"""
    length = len(payload)
    head = bytes([0x80 | opcode])
    if length < 126:
        head += bytes([0x80 | length])
    elif length < 65536:
        head += bytes([0x80 | 126]) + length.to_bytes(2, "big")
    else:
        head += bytes([0x80 | 127]) + length.to_bytes(8, "big")
    mask = os.urandom(4)
    masked = bytes(byte ^ mask[index & 3] for index, byte in enumerate(payload))
    return head + mask + masked


def parse_server_frame(buffer: bytes):
    """解服务端帧（不掩码）；数据不足返回 None。"""
    if len(buffer) < 2:
        return None
    b0, b1 = buffer[0], buffer[1]
    if not b0 & 0x80:
        raise ValueError("不支持分片帧")
    opcode = b0 & 0x0F
    masked = bool(b1 & 0x80)
    length = b1 & 0x7F
    offset = 2
    if length == 126:
        if len(buffer) < offset + 2:
            return None
        length = int.from_bytes(buffer[offset:offset + 2], "big")
        offset += 2
    elif length == 127:
        if len(buffer) < offset + 8:
            return None
        length = int.from_bytes(buffer[offset:offset + 8], "big")
        offset += 8
    if masked:
        if len(buffer) < offset + 4:
            return None
        mask = buffer[offset:offset + 4]
        offset += 4
        if len(buffer) < offset + length:
            return None
        data = bytes(byte ^ mask[index & 3] for index, byte in enumerate(buffer[offset:offset + length]))
    else:
        if len(buffer) < offset + length:
            return None
        data = buffer[offset:offset + length]
    return opcode, data, buffer[offset + length:]


def http_get_headers(host: str, port: int, path: str) -> tuple[int, dict[str, str]]:
    """最小 HTTP GET：只要状态行与响应头（`Connection: close` 由服务端收尾）。"""
    with socket.create_connection((host, port), timeout=5.0) as sock:
        request = (
            f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n"
        )
        sock.sendall(request.encode("ascii"))
        sock.settimeout(5.0)
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = sock.recv(4096)
            if not chunk:
                break
            data += chunk
    head = data.split(b"\r\n\r\n", 1)[0].decode("latin-1").split("\r\n")
    status = int(head[0].split(" ")[1])
    headers: dict[str, str] = {}
    for line in head[1:]:
        name, _, value = line.partition(":")
        if name:
            headers[name.strip().lower()] = value.strip()
    return status, headers


def fetch_sid(host: str, port: int) -> str:
    status, headers = http_get_headers(host, port, "/")
    if status != 200:
        raise RuntimeError(f"GET / 返回 {status}")
    cookie = headers.get("set-cookie", "")
    for part in cookie.split(";"):
        key, _, value = part.strip().partition("=")
        if key == "sid" and len(value) == 32:
            return value
    raise RuntimeError("GET / 未下发 sid cookie")


def fetch_healthz(host: str, port: int) -> dict:
    """完整读 `/healthz`（需要 body 字段，不能只取响应头）。"""
    with socket.create_connection((host, port), timeout=5.0) as sock:
        sock.sendall(
            f"GET /healthz HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n".encode("ascii")
        )
        sock.settimeout(5.0)
        raw = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            raw += chunk
    body = raw.split(b"\r\n\r\n", 1)[1] if b"\r\n\r\n" in raw else b"{}"
    try:
        return json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {"ok": False, "browsers": -1, "tcp_connected": False}


# --------------------------------------------------------------------------- browser
class BrowserClient:
    """一条浏览器会话：HTTP 取 sid → WS 握手 → JOIN → 等消息。"""

    def __init__(self, host: str, port: int, index: int, answer):
        self.nickname = f"网页学生{index:02d}"
        self.answer = answer
        self.sid = ""
        self.sock: socket.socket | None = None
        self.qid = ""
        self.qtype = messages.Q_SINGLE
        self.send_ts = 0.0
        self.latency_ms: float | None = None
        self.errors: list[int] = []

        self.ws_open = threading.Event()
        self.joined = threading.Event()
        self.q_started = threading.Event()
        self.acked = threading.Event()
        self.dup = threading.Event()
        self.closed = threading.Event()

        self._host = host
        self._port = port
        self._send_lock = threading.Lock()
        self._buf = b""
        self._reader: threading.Thread | None = None

    # ---------------------------------------------------------------- 阶段 1/2
    def connect(self) -> None:
        self.sid = fetch_sid(self._host, self._port)
        sock = socket.create_connection((self._host, self._port), timeout=5.0)
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        request = (
            "GET /ws HTTP/1.1\r\n"
            f"Host: {self._host}:{self._port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n"
            f"Origin: http://{self._host}:{self._port}\r\n"
            f"Cookie: sid={self.sid}\r\n"
            "\r\n"
        )
        sock.sendall(request.encode("ascii"))
        sock.settimeout(5.0)
        data = b""
        while b"\r\n\r\n" not in data:
            chunk = sock.recv(4096)
            if not chunk:
                raise RuntimeError("WS 握手阶段连接被关闭")
            data += chunk
        head, _, rest = data.partition(b"\r\n\r\n")
        status = int(head.decode("latin-1").split("\r\n")[0].split(" ")[1])
        if status != 101:
            raise RuntimeError(f"WS 握手返回 {status}")
        self.sock = sock
        self._buf = rest
        self.ws_open.set()
        self._reader = threading.Thread(target=self._reader_loop, name=f"ws-{self.sid[:6]}", daemon=True)
        self._reader.start()

    def join(self) -> None:
        self._send_json({"type": "JOIN", "nickname": self.nickname})

    # ---------------------------------------------------------------- 阶段 3
    def submit(self, qid: str) -> bool:
        if self.sock is None:
            return False
        self.send_ts = time.monotonic()
        return self._send_json(
            {
                "type": messages.SUBMIT,
                "qid": qid,
                "answer": self.answer,
                "nonce": f"n-{self.sid}",
                "local_ts": messages.now_ts(),
            }
        )

    def close(self) -> None:
        self.closed.set()
        if self.sock is None:
            return
        try:
            self._send_frame(b"\x03\xe8", opcode=0x8)  # close 1000
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass

    # ---------------------------------------------------------------- io
    def _send_frame(self, payload: bytes, opcode: int = 0x1) -> bool:
        if self.sock is None:
            return False
        try:
            with self._send_lock:
                self.sock.sendall(client_frame(payload, opcode))
            return True
        except OSError:
            return False

    def _send_json(self, obj: dict) -> bool:
        text = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
        return self._send_frame(text.encode("utf-8"))

    def _reader_loop(self) -> None:
        assert self.sock is not None
        self.sock.settimeout(0.5)
        while not self.closed.is_set():
            try:
                chunk = self.sock.recv(4096)
            except socket.timeout:
                continue
            except OSError:
                break
            if not chunk:
                break
            self._buf += chunk
            while True:
                parsed = parse_server_frame(self._buf)
                if parsed is None:
                    break
                opcode, payload, self._buf = parsed
                if opcode == 0x1:
                    self._on_text(payload)
                elif opcode == 0x8:
                    self.closed.set()
                    return
                elif opcode == 0x9:
                    self._send_frame(payload, opcode=0xA)

    def _on_text(self, payload: bytes) -> None:
        try:
            msg = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return
        if not isinstance(msg, dict):
            return
        msg_type = msg.get("type")
        if msg_type == "SESSION" and msg.get("joined"):
            self.joined.set()
        elif msg_type == messages.Q_STARTED:
            self.qid = str(msg.get("qid", ""))
            self.qtype = str(msg.get("qtype") or messages.Q_SINGLE)
            self.q_started.set()
        elif msg_type == messages.SUBMIT_ACK:
            if self.send_ts:
                self.latency_ms = (time.monotonic() - self.send_ts) * 1000.0
            self.acked.set()
        elif msg_type == messages.SUBMIT_DUP:
            self.dup.set()
        elif msg_type == messages.ERROR:
            self.errors.append(int(msg.get("code", 0)))


# --------------------------------------------------------------------------- teacher
class TeacherProbe:
    """老师探针（TCP）：发题 / 收卷 / 记录最后一条 STATS。"""

    def __init__(self, host: str, port: int, room_id: str):
        self.client = NetClient(host, port, room_id, heartbeat_s=30, auto_reconnect=False, on_message=self._on_message)
        self.welcomed = threading.Event()
        self.closed = threading.Event()
        self.submitted = 0
        self.total = 0
        self.correct_count = 0

    def connect(self) -> bool:
        if not self.client.connect():
            return False
        return bool(self.client.join("T-load-ws", "压测老师", messages.ROLE_TEACHER, token="token-T-load-ws"))

    def start(self, qid: str) -> bool:
        return self.client.send(messages.make(messages.Q_START, self.client.room_id, qid=qid))

    def close_question(self, qid: str) -> bool:
        return self.client.send(messages.make(messages.Q_CLOSE, self.client.room_id, qid=qid))

    def close(self) -> None:
        self.client.close()

    def _on_message(self, msg: dict) -> None:
        msg_type = msg.get("type")
        if msg_type == messages.WELCOME:
            self.welcomed.set()
        elif msg_type == messages.STATS:
            self.submitted = int(msg.get("submitted") or 0)
            self.total = int(msg.get("total") or 0)
            self.correct_count = int(msg.get("correct_count") or 0)
        elif msg_type == messages.Q_CLOSED:
            self.closed.set()


# --------------------------------------------------------------------------- runner
def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, math.ceil(pct / 100.0 * len(ordered)) - 1))
    return ordered[index]


def run_load(
    host: str,
    port: int,
    server_port: int,
    room_id: str,
    browsers: int,
    qid: str,
    answer,
    *,
    ack_timeout_s: float,
    recycle_wait_s: float,
    server=None,
    bridge=None,
) -> dict:
    clients = [BrowserClient(host, port, i, answer) for i in range(browsers)]
    teacher = TeacherProbe(host, server_port, room_id)
    opened: list[BrowserClient] = []
    joined: list[BrowserClient] = []
    report: dict = {
        "room_id": room_id,
        "qid": qid,
        "browsers": browsers,
        "mode": "inproc" if server is not None else "remote",
        "ts": messages.now_ts(),
        "connect_s": 0.0,
        "join_s": 0.0,
        "submit": {"ok": 0, "all_ack_s": 0.0, "p50_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0},
        "acked": 0,
        "dup": 0,
        "db": {"rows": None, "duplicates": None},
        "stats": {"submitted": 0, "total": 0, "correct_count": 0},
        "healthz": {"while_open": {}, "after_close": {}},
        "errors_by_code": {},
        "recycle": {"baseline_threads": 0, "threads_after_60s": 0, "recycle_s": None},
        "checks": {},
    }

    try:
        if not teacher.connect() or not teacher.welcomed.wait(5.0):
            raise RuntimeError("老师端 JOIN 失败")

        # ---------------- 阶段 1+2：40 路 GET / + WS 握手
        connect_start = time.monotonic()
        connect_errors: list[str] = []

        def connect_worker(client: BrowserClient) -> None:
            try:
                client.connect()
            except Exception as exc:  # noqa: BLE001 - 压测脚本记录后继续
                connect_errors.append(f"{client.nickname}: {exc}")

        threads = [
            threading.Thread(target=connect_worker, args=(c,), name=f"ws-conn-{i}", daemon=True)
            for i, c in enumerate(clients)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        report["connect_s"] = round(time.monotonic() - connect_start, 3)
        opened = [c for c in clients if c.ws_open.is_set()]
        print(f"[1/5] GET/ + WS 握手 {len(opened)}/{browsers}，耗时 {report['connect_s']}s")

        # ---------------- 阶段 3：JOIN → SESSION(joined=true)
        join_start = time.monotonic()
        for client in opened:
            client.join()
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not all(c.joined.is_set() for c in opened):
            time.sleep(0.02)
        report["join_s"] = round(time.monotonic() - join_start, 3)
        joined = [c for c in opened if c.joined.is_set()]
        report["healthz"]["while_open"] = fetch_healthz(host, port)
        print(f"[2/5] JOIN 成功 {len(joined)}/{browsers}，耗时 {report['join_s']}s，"
              f"healthz browsers={report['healthz']['while_open'].get('browsers')}")

        if not joined:
            raise RuntimeError("没有浏览器完成 JOIN，无法继续")

        # ---------------- 阶段 4：老师发题 + Barrier 对齐提交
        baseline_threads = server.conn_thread_count if server is not None else 0
        report["recycle"]["baseline_threads"] = baseline_threads
        if not teacher.start(qid):
            raise RuntimeError("老师端 Q_START 发送失败")
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not all(c.q_started.is_set() for c in joined):
            time.sleep(0.02)
        started = sum(1 for c in joined if c.q_started.is_set())
        print(f"[3/5] 收到 Q_STARTED {started}/{len(joined)}")

        barrier = threading.Barrier(len(joined))
        submit_errors: list[str] = []

        def submit_worker(client: BrowserClient) -> None:
            try:
                barrier.wait(timeout=5.0)
            except threading.BrokenBarrierError:
                submit_errors.append(f"{client.nickname}: barrier broken")
                return
            if not client.submit(client.qid or qid):
                submit_errors.append(f"{client.nickname}: send failed")

        threads = [
            threading.Thread(target=submit_worker, args=(c,), name=f"ws-submit-{i}", daemon=True)
            for i, c in enumerate(joined)
        ]
        submit_start = time.monotonic()
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        for client in joined:
            client.acked.wait(ack_timeout_s)
        report["submit"]["all_ack_s"] = round(time.monotonic() - submit_start, 3)

        acked = [c for c in joined if c.acked.is_set()]
        latencies = [c.latency_ms for c in acked if c.latency_ms is not None]
        report["acked"] = len(acked)
        report["dup"] = sum(1 for c in joined if c.dup.is_set())
        report["submit"]["ok"] = len(acked)
        if latencies:
            report["submit"]["p50_ms"] = round(percentile(latencies, 50), 1)
            report["submit"]["p99_ms"] = round(percentile(latencies, 99), 1)
            report["submit"]["max_ms"] = round(max(latencies), 1)
        print(f"[4/5] SUBMIT ACK {len(acked)}/{len(joined)}，全部返回 {report['submit']['all_ack_s']}s，"
              f"P50={report['submit']['p50_ms']}ms P99={report['submit']['p99_ms']}ms")

        # ---------------- 阶段 5：收卷 + 校验落库/线程
        if not teacher.close_question(qid):
            raise RuntimeError("老师端 Q_CLOSE 发送失败")
        teacher.closed.wait(5.0)
        time.sleep(0.2)
        report["stats"] = {
            "submitted": teacher.submitted,
            "total": teacher.total,
            "correct_count": teacher.correct_count,
        }
        if server is not None:
            rows = server.store.count_submissions(room_id, qid)
            submissions = server.store.list_submissions(room_id, qid)
            duplicates = len(submissions) - len({student_id for student_id, _ in submissions})
            report["db"] = {"rows": rows, "duplicates": duplicates}
            print(f"[5/5] DB 行数={rows}，重复学生={duplicates}，STATS.submitted={teacher.submitted}")
        else:
            print(f"[5/5] 远端模式无法读 DB，STATS.submitted={teacher.submitted}")

        codes: dict[str, int] = {}
        for client in clients:
            for code in client.errors:
                key = str(code)
                codes[key] = codes.get(key, 0) + 1
        report["errors_by_code"] = codes
    finally:
        for client in clients:
            client.close()
        teacher.close()
        time.sleep(0.5)  # 等桥的 WS 循环把 conns 摘掉，healthz 才是真实值
        report["healthz"]["after_close"] = fetch_healthz(host, port)
        if bridge is not None:
            bridge.shutdown()  # 释放每会话 TCP，否则 grace=90s 内线程不会回落
        if server is not None:
            start = time.monotonic()
            recycled_at = None
            while time.monotonic() - start < recycle_wait_s:
                if server.conn_thread_count <= 1:
                    recycled_at = time.monotonic() - start
                    break
                time.sleep(0.5)
            report["recycle"]["threads_after_60s"] = server.conn_thread_count
            report["recycle"]["recycle_s"] = None if recycled_at is None else round(recycled_at, 1)
            print(
                f"      conn_threads {report['recycle']['baseline_threads']} → "
                f"{report['recycle']['threads_after_60s']}，回收耗时 "
                f"{report['recycle']['recycle_s'] if recycled_at is not None else '未在窗口内'}"
            )

    report["checks"] = {
        "connect_all": len(opened) == browsers,
        "join_all": len(joined) == browsers,
        "ack_all": report["acked"] == browsers,
        "db_rows_eq_browsers": report["db"]["rows"] == browsers if server is not None else True,
        "db_no_duplicates": report["db"]["duplicates"] == 0 if server is not None else True,
        "stats_submitted_eq_browsers": report["stats"]["submitted"] == browsers,
        "healthz_browsers_zero": report["healthz"]["after_close"].get("browsers") == 0,
        "perf_connect_le_5s": report["connect_s"] <= 5.0,
        "perf_p99_le_300ms": report["submit"]["p99_ms"] <= 300.0,
    }
    return report


# --------------------------------------------------------------------------- 进程内
def start_inproc(config_path: Path):
    from server.main import ClassLiveServer, load_config
    from web.bridge import Bridge

    tmp = tempfile.TemporaryDirectory()
    config = load_config(config_path)
    server_cfg = dict(config.get("server", {}))
    server_cfg["host"] = "127.0.0.1"
    server_cfg["port"] = 0
    config["server"] = server_cfg
    storage = dict(config.get("storage", {}))
    storage["path"] = str(Path(tmp.name) / "load_ws.db")
    config["storage"] = storage
    server = ClassLiveServer(config)
    threading.Thread(target=server.serve_forever, name="load-ws-server", daemon=True).start()

    for _ in range(100):
        if server._sock is not None:
            break
        time.sleep(0.05)
    if server._sock is None:
        tmp.cleanup()
        raise RuntimeError("进程内服务端未能在 5s 内监听")
    server_port = server._sock.getsockname()[1]

    room = config.get("room", {})
    bridge = Bridge(
        host="127.0.0.1",
        port=0,
        server_host="127.0.0.1",
        server_port=server_port,
        room_id=str(room.get("room_id") or "demo-room"),
        room_title=str(room.get("title") or ""),
        session_dir=Path(tmp.name) / "web",
        grace_s=90.0,
    )
    httpd = bridge.start_background()
    return server, bridge, httpd, server_port, bridge.port, tmp


def write_report(report: dict, path: Path | None) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"报告已写入 {path}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="40 浏览器 WS 压测（A3/A6）")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080, help="非 --inproc 时的桥端口")
    parser.add_argument("--server-port", type=int, default=9000, help="非 --inproc 时的服务端端口（老师探针用）")
    parser.add_argument("--browsers", type=int, default=40)
    parser.add_argument("--qid", default="Q1")
    parser.add_argument("--answer", default="A", help="single 用 A；multi 用 A,C；fill 用文本")
    parser.add_argument("--ack-timeout-s", type=float, default=10.0)
    parser.add_argument("--recycle-wait-s", type=float, default=60.0)
    parser.add_argument("--inproc", action="store_true", help="进程内自起服务端 + 桥")
    parser.add_argument("--config", default=str(ROOT / "config.json"))
    parser.add_argument("--report", default="", help="JSON 报告路径；留空则不落盘")
    args = parser.parse_args(argv)

    answer = args.answer
    if isinstance(answer, str) and "," in answer:
        answer = [part.strip().upper() for part in answer.split(",") if part.strip()]

    server = bridge = httpd = tmp = None
    host, bridge_port = args.host, args.port
    server_port = args.server_port
    room_id = ""
    try:
        if args.inproc:
            from server.main import load_config

            server, bridge, httpd, server_port, bridge_port, tmp = start_inproc(Path(args.config))
            room_id = bridge.room_id
            print(f"进程内服务端 127.0.0.1:{server_port}，桥 127.0.0.1:{bridge_port}")
        else:
            room_id = load_room_id(Path(args.config))
            print(f"压测既有桥 {host}:{bridge_port}，服务端 {host}:{server_port}（room={room_id}）")

        report = run_load(
            host,
            bridge_port,
            server_port,
            room_id,
            args.browsers,
            args.qid,
            answer,
            ack_timeout_s=args.ack_timeout_s,
            recycle_wait_s=args.recycle_wait_s,
            server=server,
            bridge=bridge,
        )
        write_report(report, Path(args.report) if args.report else None)

        hard = [
            report["checks"]["connect_all"],
            report["checks"]["join_all"],
            report["checks"]["ack_all"],
            report["checks"]["db_rows_eq_browsers"],
            report["checks"]["stats_submitted_eq_browsers"],
            report["checks"]["healthz_browsers_zero"],
        ]
        return 0 if all(hard) else 1
    except KeyboardInterrupt:
        print("收到 Ctrl+C，退出")
        return 130
    except Exception:
        traceback.print_exc()
        return 1
    finally:
        if bridge is not None:
            bridge.shutdown()
        if httpd is not None:
            try:
                httpd.server_close()
            except Exception:
                pass
        if server is not None:
            server.shutdown()
        if tmp is not None:
            tmp.cleanup()


def load_room_id(config_path: Path) -> str:
    try:
        return str(json.loads(config_path.read_text(encoding="utf-8")).get("room", {}).get("room_id") or "demo-room")
    except (OSError, json.JSONDecodeError):
        return "demo-room"


if __name__ == "__main__":
    sys.exit(main())
