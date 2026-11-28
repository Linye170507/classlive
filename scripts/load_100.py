"""B5/B6：100 并发压测（对应《第四周实施方案》§2.8 与 §5.2 指标表）。

工具形态：单进程 100 线程，每线程一个 `NetClient`（与真实服务端同协议），
不另写模拟逻辑；老师端同样用 `NetClient` 发 `Q_START` / `Q_CLOSE`。

五个阶段：
  1. 100 线程错峰 JOIN（0~200ms）      → JOIN 成功率与耗时
  2. 老师 Q_START                      → 等全部学生收到 Q_STARTED
  3. barrier 对齐后 100 线程同时 SUBMIT → 每条 ACK 的 (send_ts → ack_ts)
  4. Q_CLOSE                           → DB 行数 == STATS.submitted == 100
  5. 全部 close                        → conn_thread_count 回落

用法：
    # 进程内自起服务端（推荐，可读 DB 行数与线程数，用临时库不污染 demo.db）
    python scripts/load_100.py --inproc --conns 100 --submits 100 --report reports/load100.json

    # 对已在运行的服务端压测（只能拿延迟与 STATS，无 DB 行数）
    python scripts/load_100.py --host 127.0.0.1 --port 9000 --conns 100 --submits 100
"""

from __future__ import annotations

import argparse
import json
import math
import random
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


# --------------------------------------------------------------------------- stats
def percentile(values: list[float], pct: float) -> float:
    """最近秩法：n=100 时 P99 即第 99 个样本，避免插值掩盖长尾。"""
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, math.ceil(pct / 100.0 * len(ordered)) - 1))
    return ordered[index]


# --------------------------------------------------------------------------- student
class LoadStudent:
    """一个压测学生：JOIN → 收 Q_STARTED → barrier → SUBMIT → 等 ACK。"""

    def __init__(
        self,
        host: str,
        port: int,
        room_id: str,
        index: int,
        answer,
        *,
        tag: str,
    ):
        self.student_id = f"{tag}-{index:03d}"
        self.token = f"token-{tag}-{index:03d}"
        self.answer = answer
        self.client: NetClient | None = None

        self.welcomed = threading.Event()
        self.q_started = threading.Event()
        self.acked = threading.Event()
        self.qid = ""
        self.qtype = messages.Q_SINGLE
        self.send_ts = 0.0
        self.ack_ts = 0.0
        self.latency_ms: float | None = None
        self.errors: list[int] = []
        self.session_id = ""

        self._host = host
        self._port = port
        self._room_id = room_id

    # ---------------------------------------------------------------- lifecycle
    def connect(self) -> bool:
        self.client = NetClient(
            self._host,
            self._port,
            self._room_id,
            heartbeat_s=30,
            auto_reconnect=False,
            on_message=self._on_message,
        )
        if not self.client.connect():
            return False
        return bool(
            self.client.join(
                self.student_id, self.student_id, messages.ROLE_STUDENT, token=self.token
            )
        )

    def wait_welcome(self, timeout: float = 5.0) -> bool:
        return self.welcomed.wait(timeout)

    def submit(self, qid: str | None = None) -> bool:
        qid = qid or self.qid
        if self.client is None:
            return False
        self.send_ts = time.monotonic()
        return self.client.send(
            messages.make(
                messages.SUBMIT,
                self._room_id,
                qid=qid,
                answer=self.answer,
                nonce=f"n-{self.student_id}",
                local_ts=messages.now_ts(),
            )
        )

    def close(self) -> None:
        if self.client is not None:
            self.client.close()

    # ---------------------------------------------------------------- callbacks
    def _on_message(self, msg: dict) -> None:
        msg_type = msg.get("type")
        if msg_type == messages.WELCOME:
            self.session_id = str(msg.get("session_id", ""))
            self.welcomed.set()
        elif msg_type == messages.Q_STARTED:
            self.qid = str(msg.get("qid", ""))
            self.qtype = str(msg.get("qtype") or messages.Q_SINGLE)
            self.q_started.set()
        elif msg_type == messages.SUBMIT_ACK:
            self.ack_ts = time.monotonic()
            if self.send_ts:
                self.latency_ms = (self.ack_ts - self.send_ts) * 1000.0
            self.acked.set()
        elif msg_type == messages.ERROR:
            self.errors.append(int(msg.get("code", 0)))


class TeacherProbe:
    """老师端探针：发题、收卷，并记录最近一条 STATS 的 submitted / total。"""

    def __init__(self, host: str, port: int, room_id: str):
        self._host = host
        self._port = port
        self._room_id = room_id
        self.client = NetClient(
            host, port, room_id, heartbeat_s=30, auto_reconnect=False, on_message=self._on_message
        )
        self.welcomed = threading.Event()
        self.closed = threading.Event()
        self.stats_submitted = 0
        self.stats_total = 0
        self.correct_count = 0

    def connect(self) -> bool:
        if not self.client.connect():
            return False
        return bool(
            self.client.join("T-load", "压测老师", messages.ROLE_TEACHER, token="token-T-load")
        )

    def start(self, qid: str) -> bool:
        return self.client.send(messages.make(messages.Q_START, self._room_id, qid=qid))

    def close_question(self, qid: str) -> bool:
        return self.client.send(messages.make(messages.Q_CLOSE, self._room_id, qid=qid))

    def close(self) -> None:
        self.client.close()

    def _on_message(self, msg: dict) -> None:
        msg_type = msg.get("type")
        if msg_type == messages.WELCOME:
            self.welcomed.set()
        elif msg_type == messages.STATS:
            self.stats_submitted = int(msg.get("submitted") or 0)
            self.stats_total = int(msg.get("total") or 0)
            self.correct_count = int(msg.get("correct_count") or 0)
        elif msg_type == messages.Q_CLOSED:
            self.closed.set()


# --------------------------------------------------------------------------- runner
def run_load(
    host: str,
    port: int,
    room_id: str,
    conns: int,
    submits: int,
    qid: str,
    answer,
    *,
    stagger_ms: float,
    ack_timeout_s: float,
    recycle_wait_s: float,
    server=None,
) -> dict:
    tag = f"ld{int(time.time())}"
    students = [LoadStudent(host, port, room_id, i, answer, tag=tag) for i in range(conns)]
    teacher = TeacherProbe(host, port, room_id)

    report: dict = {
        "room_id": room_id,
        "qid": qid,
        "conns": conns,
        "submits": min(submits, conns),
        "mode": "inproc" if server is not None else "remote",
        "ts": messages.now_ts(),
        "join": {"ok": 0, "elapsed_s": 0.0},
        "submit": {"ok": 0, "all_ack_s": 0.0, "p50_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0},
        "db": {"rows": None, "duplicates": None},
        "stats": {"submitted": 0, "total": 0, "correct_count": 0},
        "errors": {"total": 0, "codes": {}},
        "recycle": {"baseline_threads": 0, "after_threads": 0, "recycle_s": None},
        "checks": {},
    }

    try:
        # ---------------- 阶段 1：错峰 JOIN
        if not teacher.connect() or not teacher.welcomed.wait(5.0):
            raise RuntimeError("老师端 JOIN 失败")
        join_start = time.monotonic()

        def join_worker(student: LoadStudent) -> None:
            if stagger_ms > 0:
                time.sleep(random.uniform(0, stagger_ms / 1000.0))
            student.connect()
            student.wait_welcome(5.0)

        join_threads = [
            threading.Thread(target=join_worker, args=(s,), name=f"join-{s.student_id}", daemon=True)
            for s in students
        ]
        for thread in join_threads:
            thread.start()
        for thread in join_threads:
            thread.join()
        report["join"]["elapsed_s"] = round(time.monotonic() - join_start, 3)
        report["join"]["ok"] = sum(1 for s in students if s.welcomed.is_set())
        print(f"[1/5] JOIN 成功 {report['join']['ok']}/{conns}，耗时 {report['join']['elapsed_s']}s")

        joined = [s for s in students if s.welcomed.is_set()]
        if len(joined) < min(2, conns):
            raise RuntimeError(f"可用学生不足：{len(joined)}/{conns}")
        submitters = joined[: report["submits"]]
        print(f"     本阶段参与并发提交 {len(submitters)} 人")

        # ---------------- 阶段 2：老师发题
        baseline_threads = server.conn_thread_count if server is not None else 0
        report["recycle"]["baseline_threads"] = baseline_threads
        if not teacher.start(qid):
            raise RuntimeError("老师端 Q_START 发送失败")
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not all(s.q_started.is_set() for s in submitters):
            time.sleep(0.02)
        started = sum(1 for s in submitters if s.q_started.is_set())
        print(f"[2/5] 收到 Q_STARTED {started}/{len(submitters)}")

        # ---------------- 阶段 3：barrier 对齐后同时提交
        barrier = threading.Barrier(len(submitters))
        submit_errors: list[str] = []

        def submit_worker(student: LoadStudent) -> None:
            try:
                barrier.wait(timeout=5.0)
            except threading.BrokenBarrierError:
                submit_errors.append(f"{student.student_id}: barrier broken")
                return
            if not student.submit(student.qid or qid):
                submit_errors.append(f"{student.student_id}: send failed")

        submit_threads = [
            threading.Thread(target=submit_worker, args=(s,), name=f"submit-{s.student_id}", daemon=True)
            for s in submitters
        ]
        submit_start = time.monotonic()
        for thread in submit_threads:
            thread.start()
        for thread in submit_threads:
            thread.join()
        for student in submitters:
            student.acked.wait(ack_timeout_s)
        report["submit"]["all_ack_s"] = round(time.monotonic() - submit_start, 3)

        acked = [s for s in submitters if s.acked.is_set()]
        latencies = [s.latency_ms for s in acked if s.latency_ms is not None]
        report["submit"]["ok"] = len(acked)
        if latencies:
            report["submit"]["p50_ms"] = round(percentile(latencies, 50), 1)
            report["submit"]["p99_ms"] = round(percentile(latencies, 99), 1)
            report["submit"]["max_ms"] = round(max(latencies), 1)
        print(
            f"[3/5] SUBMIT ACK {len(acked)}/{len(submitters)}，"
            f"全部返回 {report['submit']['all_ack_s']}s，"
            f"P50={report['submit']['p50_ms']}ms P99={report['submit']['p99_ms']}ms"
        )

        # ---------------- 阶段 4：收卷 + 校验落库
        if not teacher.close_question(qid):
            raise RuntimeError("老师端 Q_CLOSE 发送失败")
        teacher.closed.wait(5.0)
        time.sleep(0.2)  # 让最后一条 STATS 落地
        report["stats"] = {
            "submitted": teacher.stats_submitted,
            "total": teacher.stats_total,
            "correct_count": teacher.correct_count,
        }
        if server is not None:
            rows = server.store.count_submissions(room_id, qid)
            submissions = server.store.list_submissions(room_id, qid)
            duplicates = len(submissions) - len({student_id for student_id, _ in submissions})
            report["db"] = {"rows": rows, "duplicates": duplicates}
            print(f"[4/5] DB 行数={rows}，重复学生={duplicates}，STATS.submitted={teacher.stats_submitted}")
        else:
            print(f"[4/5] 远端模式无法读 DB，STATS.submitted={teacher.stats_submitted}")

        # ---------------- 汇总错误
        codes: dict[str, int] = {}
        for student in students:
            for code in student.errors:
                key = str(code)
                codes[key] = codes.get(key, 0) + 1
        report["errors"]["total"] = sum(codes.values())
        report["errors"]["codes"] = codes
    finally:
        # ---------------- 阶段 5：全部 close，观察线程回收
        for student in students:
            student.close()
        teacher.close()
        if server is not None:
            start = time.monotonic()
            recycled_at = None
            while time.monotonic() - start < recycle_wait_s:
                if server.conn_thread_count <= 1:
                    recycled_at = time.monotonic() - start
                    break
                time.sleep(0.5)
            report["recycle"]["after_threads"] = server.conn_thread_count
            report["recycle"]["recycle_s"] = None if recycled_at is None else round(recycled_at, 1)
            print(
                f"[5/5] conn_threads {report['recycle']['baseline_threads']} → "
                f"{report['recycle']['after_threads']}，回收耗时 "
                f"{report['recycle']['recycle_s'] if recycled_at is not None else '未在窗口内'}"
            )

    # ---------------- 验收判定（性能只警告，正确性失败才返回非 0）
    # O-5：JOIN 失败时实际参与提交的人少于请求值，expect 必须按实际 submitters 计，
    # 否则 ack/db/stats 三项会因口径不符恒定判失败。
    expect = len(submitters)
    join_ok = report["join"]["ok"] == report["conns"]
    ack_ok = report["submit"]["ok"] == expect
    db_ok = report["db"]["rows"] == expect if server is not None else True
    dup_ok = (report["db"]["duplicates"] == 0) if server is not None else True
    stats_ok = report["stats"]["submitted"] == expect
    report["checks"] = {
        "join_all": join_ok,
        "ack_all": ack_ok,
        "db_rows_eq_submits": db_ok,
        "db_no_duplicates": dup_ok,
        "stats_submitted_eq_submits": stats_ok,
        "perf_ack_le_3s": report["submit"]["all_ack_s"] <= 3.0,
        "perf_p50_le_50ms": report["submit"]["p50_ms"] <= 50.0,
        "perf_p99_le_300ms": report["submit"]["p99_ms"] <= 300.0,
    }
    return report


def start_inproc(config_path: Path):
    """进程内服务端：端口 0 + 临时库，避免压测数据写进 demo.db。"""
    from server.main import ClassLiveServer, load_config

    tmp = tempfile.TemporaryDirectory()
    config = load_config(config_path)
    server_cfg = dict(config.get("server", {}))
    server_cfg["host"] = "127.0.0.1"
    server_cfg["port"] = 0
    config["server"] = server_cfg
    storage = dict(config.get("storage", {}))
    storage["path"] = str(Path(tmp.name) / "load100.db")
    config["storage"] = storage
    server = ClassLiveServer(config)
    thread = threading.Thread(target=server.serve_forever, name="load-100-server", daemon=True)
    thread.start()

    for _ in range(100):
        if server._sock is not None:
            break
        time.sleep(0.05)
    if server._sock is None:
        tmp.cleanup()
        raise RuntimeError("进程内服务端未能在 5s 内监听")
    port = server._sock.getsockname()[1]
    return server, port, tmp


def write_report(report: dict, path: Path | None) -> None:
    if path is None:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"报告已写入 {path}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="100 并发压测（B5/B6）")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--room", default="demo-room")
    parser.add_argument("--conns", "--count", dest="conns", type=int, default=100, help="并发连接数")
    parser.add_argument("--submits", type=int, default=0, help="并发提交人数；0 表示等于 --conns")
    parser.add_argument("--qid", default="Q1")
    parser.add_argument("--answer", default="A", help="single 用 A；multi 用 A,C；fill 用文本")
    parser.add_argument("--stagger-ms", type=float, default=200.0, help="JOIN 错峰窗口（0~N ms）")
    parser.add_argument("--ack-timeout-s", type=float, default=10.0)
    parser.add_argument("--recycle-wait-s", type=float, default=60.0)
    parser.add_argument("--inproc", action="store_true", help="进程内自起服务端（可读 DB/线程数）")
    parser.add_argument("--config", default=str(ROOT / "config.json"))
    parser.add_argument("--report", default="", help="JSON 报告路径；留空则不落盘")
    args = parser.parse_args(argv)

    answer = args.answer
    if isinstance(answer, str) and "," in answer and len(answer.split(",")) > 1:
        answer = [part.strip().upper() for part in answer.split(",") if part.strip()]

    server = None
    tmp = None
    try:
        if args.inproc:
            server, port, tmp = start_inproc(Path(args.config))
            print(f"进程内服务端已监听 127.0.0.1:{port}")
        else:
            port = args.port
            print(f"压测既有服务端 {args.host}:{port}")
        report = run_load(
            args.host,
            port,
            args.room,
            args.conns,
            args.submits or args.conns,
            args.qid,
            answer,
            stagger_ms=args.stagger_ms,
            ack_timeout_s=args.ack_timeout_s,
            recycle_wait_s=args.recycle_wait_s,
            server=server,
        )
        report_path = Path(args.report) if args.report else None
        write_report(report, report_path)

        hard_checks = [
            report["checks"]["join_all"],
            report["checks"]["ack_all"],
            report["checks"]["db_rows_eq_submits"],
            report["checks"]["db_no_duplicates"],
            report["checks"]["stats_submitted_eq_submits"],
        ]
        return 0 if all(hard_checks) else 1
    except KeyboardInterrupt:
        print("收到 Ctrl+C，退出")
        return 130
    except Exception:
        traceback.print_exc()
        return 1
    finally:
        if server is not None:
            server.shutdown()
        if tmp is not None:
            tmp.cleanup()


if __name__ == "__main__":
    sys.exit(main())
