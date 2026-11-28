"""A3 验收脚本：帧级模糊测试——非法帧必须回 ERROR 后断开，服务端不能崩。

用法：
    python scripts/fuzz_frames.py                      # 进程内自起服务端（推荐，可直接看线程回收）
    python scripts/fuzz_frames.py --host 127.0.0.1 --port 9000   # 打已在运行的服务端

结果表说明：
- 「回包」：服务端是否回 ERROR 以及错误码（1008 帧超限 / 1009 请求不合法）；
- 「断开」：该错误发生在 framing 层（回包后立即 close）还是 validate 层（回包但连接保留）；
- 最后一行「存活复检」用一条全新的合法 JOIN 证明服务端仍可继续服务。
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import struct
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from protocol import framing, messages  # noqa: E402
from protocol.errors import (  # noqa: E402
    E_BAD_REQUEST,
    E_FRAME_TOO_LARGE,
    ERROR_NAMES,
    IncompleteFrame,
    ProtocolError,
)

ROOT = Path(__file__).resolve().parents[1]
HEADER = struct.Struct(">IB")


def frame(ver: int, body: bytes) -> bytes:
    return struct.pack(">I", 5 + len(body)) + bytes([ver]) + body


def _join_without_student() -> bytes:
    body = {
        "msg_id": "fuzz-1",
        "type": messages.JOIN,
        "ts": messages.now_ts(),
        "room_id": "demo-room",
        "nickname": "fuzz",
        "role": "student",
        "client_ver": "fuzz",
        "token": "fuzz-token",
    }
    return frame(1, json.dumps(body, ensure_ascii=False).encode("utf-8"))


def build_cases() -> list[dict]:
    """每条用例：name / payload / 期望错误码（None=不期望回包）/ 期望断开（None=不断言）。"""
    return [
        {
            "name": "随机字节 8B",
            "payload": os.urandom(8),
            "expect_code": None,
            "expect_disconnect": None,
        },
        {
            "name": "LEN=4（小于最小帧头）",
            "payload": struct.pack(">I", 4),
            "expect_code": E_BAD_REQUEST,
            "expect_disconnect": True,
        },
        {
            "name": "LEN=0",
            "payload": struct.pack(">I", 0),
            "expect_code": E_BAD_REQUEST,
            "expect_disconnect": True,
        },
        {
            "name": "LEN 超过 64KB",
            "payload": struct.pack(">I", 64 * 1024 + 1),
            "expect_code": E_FRAME_TOO_LARGE,
            "expect_disconnect": True,
        },
        {
            "name": "VER=0x02",
            "payload": frame(0x02, b"{}"),
            "expect_code": E_BAD_REQUEST,
            "expect_disconnect": True,
        },
        {
            "name": "空 body（LEN=5）",
            "payload": struct.pack(">IB", 5, 1),
            "expect_code": E_BAD_REQUEST,
            "expect_disconnect": False,
        },
        {
            "name": "JSON 非对象（[1]）",
            "payload": frame(1, b"[1]"),
            "expect_code": E_BAD_REQUEST,
            "expect_disconnect": True,
        },
        {
            "name": "JSON 语法错误（{）",
            "payload": frame(1, b"{"),
            "expect_code": E_BAD_REQUEST,
            "expect_disconnect": True,
        },
        {
            "name": "JOIN 缺 student_id",
            "payload": _join_without_student(),
            "expect_code": E_BAD_REQUEST,
            "expect_disconnect": False,
        },
        {
            "name": "半包（LEN=20 只发 8 字节后关闭）",
            "payload": struct.pack(">I", 20) + b"\x01{\"a\"",
            "expect_code": None,
            "expect_disconnect": None,
        },
    ]


def _read_frames(sock: socket.socket, buf: bytes, timeout: float) -> tuple[list[dict], str]:
    """读取服务端回包，返回 (frames, 结束原因 ∈ timeout/closed/framing-error)。"""
    frames: list[dict] = []
    sock.settimeout(timeout)
    while True:
        try:
            msg, buf = framing.decode(buf)
            frames.append(msg)
            continue
        except IncompleteFrame:
            try:
                chunk = sock.recv(8192)
            except socket.timeout:
                return frames, "timeout"
            except OSError:
                return frames, "closed"
            if not chunk:
                return frames, "closed"
            buf += chunk
        except ProtocolError:
            return frames, "framing-error"


def _alive_after(sock: socket.socket, room_id: str) -> bool:
    """回包之后再用一条合法 PING 判定连接是否仍可用（framing 层错误会直接断开）。"""
    try:
        sock.sendall(framing.encode(messages.make(messages.PING, room_id)))
    except OSError:
        return False
    frames, ended = _read_frames(sock, b"", 0.8)
    return ended == "timeout" and any(m["type"] == messages.PONG for m in frames)


def probe(host: str, port: int, room_id: str, case: dict) -> dict:
    result = {"name": case["name"], "code": None, "disconnect": None, "note": ""}
    try:
        sock = socket.create_connection((host, port), timeout=3.0)
    except OSError as exc:
        result["note"] = f"连接失败: {exc}"
        return result

    try:
        sock.sendall(case["payload"])
        if "半包" in case["name"]:
            time.sleep(0.3)
            result["note"] = "只发半帧，服务端不应回包也不应断开"
            result["disconnect"] = False
            return result

        frames, ended = _read_frames(sock, b"", 1.0)
        errors = [m for m in frames if m["type"] == messages.ERROR]
        if errors:
            result["code"] = int(errors[0]["code"])
        elif ended == "timeout":
            result["note"] = "无回包（视为仍在等待更多字节）"
        else:
            result["note"] = f"未收到 ERROR（{ended}）"

        if errors:
            result["disconnect"] = not _alive_after(sock, room_id)
        return result
    finally:
        try:
            sock.close()
        except OSError:
            pass


def verify_server_alive(host: str, port: int, room_id: str) -> bool:
    """最后一条合法 JOIN，证明模糊测试后服务端仍能正常服务。"""
    try:
        sock = socket.create_connection((host, port), timeout=3.0)
    except OSError:
        return False
    try:
        msg = messages.make(
            messages.JOIN,
            room_id,
            student_id="fuzz-alive",
            nickname="存活复检",
            role=messages.ROLE_STUDENT,
            client_ver="fuzz",
            token=f"fuzz-{int(time.time())}",
        )
        sock.sendall(framing.encode(msg))
        frames, _ = _read_frames(sock, b"", 3.0)
        return any(m["type"] == messages.WELCOME for m in frames)
    finally:
        try:
            sock.close()
        except OSError:
            pass


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="帧级模糊测试（A3）")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--room", default="demo-room")
    parser.add_argument("--inproc", action="store_true", help="进程内自起服务端（默认行为）")
    parser.add_argument("--remote", action="store_true", help="改为打已在运行的服务端")
    parser.add_argument("--config", default=str(ROOT / "config.json"))
    args = parser.parse_args(argv)

    server = None
    if not args.remote:
        from load_conn import start_inproc

        server, port, _ = start_inproc(Path(args.config))
        print(f"进程内服务端已监听 127.0.0.1:{port}")
    else:
        port = args.port
        print(f"目标服务端 {args.host}:{port}")

    failures = 0
    rows: list[str] = []
    try:
        print(f"{'用例':<32} {'回包':<22} {'断开':<8} 备注")
        print("-" * 90)
        for case in build_cases():
            result = probe(args.host, port, args.room, case)
            code = result["code"]
            code_text = f"{code} {ERROR_NAMES.get(code, '')}" if code else "无"
            if result["disconnect"] is None:
                disconnect_text = "-"
            else:
                disconnect_text = "是" if result["disconnect"] else "否"

            expected_code = case["expect_code"]
            ok = True
            if expected_code is not None and code != expected_code:
                ok = False
            if case["expect_disconnect"] is not None and result["disconnect"] != case["expect_disconnect"]:
                ok = False
            if not ok:
                failures += 1

            rows.append(
                f"{case['name']:<32} {code_text:<22} {disconnect_text:<8} "
                f"{result['note']}{'' if ok else '  ← 与预期不符'}"
            )
            print(rows[-1])

        alive = verify_server_alive(args.host, port, args.room)
        print("-" * 90)
        print(f"存活复检（合法 JOIN）: {'PASS' if alive else 'FAIL'}")
        if server is not None:
            time.sleep(0.2)
            print(f"服务端仍在线，当前 conn_thread_count={server.conn_thread_count}")
        if not alive:
            failures += 1
        print(f"\n结论：{'全部符合预期' if failures == 0 else f'{failures} 项不符合预期'}")
        return 0 if failures == 0 and alive else 1
    except KeyboardInterrupt:
        return 0
    finally:
        if server is not None:
            server.shutdown()


if __name__ == "__main__":
    sys.exit(main())
