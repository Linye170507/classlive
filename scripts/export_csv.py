"""A4：CSV 只读导出（W5 方案 §2.5）。

独立进程 + 只读 SQLite 连接（`file:<db>?mode=ro` + `uri=True`），不与服务端写线程抢锁。
两个产物：
  - `reports/submissions.csv`：提交明细（多选输出 `A,C`，与 `Q_CLOSED.correct` 同口径）
  - `reports/summary.csv`   ：按题汇总（submitted/total/correct_count/correct_rate/counts/avg_score）
  - `reports/students.csv`  ：按学生汇总（提交数、完全正确数、得分总和、均分、错题清单）

v1.14 起：`submissions.score` 记录多选部分得分（0~1）；旧库无该列时由迁移/只读导出回退为
`is_correct` 的 0/1，保证历史数据仍可导出。

编码 `utf-8-sig`、换行 `\\r\\n`，Excel 双击即开不乱码。空库只写表头，退出码 0；
库不存在或读取失败则退出码 1 且**不生成空报告**（避免把读失败伪装成没有数据）。
"""

from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from server.store import _decode_answer  # noqa: E402 - 与写库同一套反序列化口径

SUBMISSION_COLUMNS = [
    "room_id",
    "qid",
    "qtype",
    "student_id",
    "nickname",
    "answer",
    "is_correct",
    "submit_ts",
    "seq",
    "score",
]
SUMMARY_COLUMNS = [
    "qid",
    "qtype",
    "stem",
    "submitted",
    "total",
    "correct_count",
    "correct_rate",
    "counts",
    "avg_score",
]
STUDENT_COLUMNS = [
    "student_id",
    "nickname",
    "submitted",
    "correct_count",
    "score_sum",
    "avg_score",
    "wrong_qids",
    "wrong_count",
]


def load_qtypes(config_path: str | Path | None) -> dict[str, dict]:
    """从 config.json 建立 qid → {qtype, stem} 映射；缺失/损坏时返回空映射（孤儿 qid 留空）。"""
    if not config_path:
        return {}
    try:
        with open(config_path, encoding="utf-8") as fp:
            config = json.load(fp)
    except (OSError, json.JSONDecodeError):
        return {}
    result: dict[str, dict] = {}
    for item in config.get("questions", []):
        qid = item.get("qid")
        if isinstance(qid, str) and qid:
            result[qid] = {
                "qtype": str(item.get("qtype") or "single"),
                "stem": str(item.get("stem") or ""),
            }
    return result


def format_answer(raw) -> str:
    """多选存储为紧凑 JSON `["A","C"]` → 导出 `A,C`；其余原样输出。"""
    if isinstance(raw, list):
        return ",".join(sorted(str(item) for item in raw))
    if isinstance(raw, str) and raw.startswith("["):
        try:
            value = json.loads(raw)
        except json.JSONDecodeError:
            return raw
        if isinstance(value, list):
            return ",".join(sorted(str(item) for item in value))
    return "" if raw is None else str(raw)


# G11：以这些字符开头的单元格会被 Excel/LibreOffice 当作公式执行（CSV 注入）。
_FORMULA_PREFIXES = ("=", "+", "-", "@", "\t", "\r")


def safe_cell(value) -> str:
    """把不可信文本转成「纯文本单元格」：公式前缀加半角单引号。

    昵称/答案都是学生自报内容，导出后可能被电子表格当公式执行；
    统一在写 CSV 前转义，导出的仍是可读原文（Excel 显示为不带引号的文本）。
    """
    text = "" if value is None else str(value)
    # v1.23：` =1+1` / `\t=1+1` 这种前置空白同样会被表格软件当公式执行，
    # 必须去掉空白后再判断前缀（控制字符也一并视为公式风险）。
    probe = text.lstrip(" \t\r\n\x0b\x0c")
    if probe.startswith(_FORMULA_PREFIXES) or (text and text[0] in "\t\r\n\x0b\x0c"):
        return "'" + text
    return text


def _connect_ro(db_path: str | Path) -> sqlite3.Connection | None:
    if not Path(db_path).exists():
        return None
    try:
        uri = f"file:{Path(db_path).resolve().as_posix()}?mode=ro"
        return sqlite3.connect(uri, uri=True, timeout=5.0)
    except sqlite3.Error:
        return None


def collect_rows(conn: sqlite3.Connection, room_id: str) -> tuple[list[tuple], dict[str, str]]:
    # 旧库可能尚未被新服务端迁移：缺 score 列时用 NULL 占位，导出仍走 is_correct 回退。
    columns = {row[1] for row in conn.execute("PRAGMA table_info(submissions)").fetchall()}
    score_expr = "score" if "score" in columns else "NULL AS score"
    submissions = conn.execute(
        f"SELECT qid, student_id, answer, is_correct, submit_ts, seq, {score_expr} "
        "FROM submissions WHERE room_id = ? ORDER BY qid, seq",
        (room_id,),
    ).fetchall()
    submissions = [
        (qid, student_id, _decode_answer(answer), is_correct, submit_ts, seq, score)
        for qid, student_id, answer, is_correct, submit_ts, seq, score in submissions
    ]
    nicknames = dict(
        conn.execute(
            "SELECT student_id, nickname FROM students WHERE room_id = ?", (room_id,)
        ).fetchall()
    )
    return submissions, nicknames


def build_summary_rows(submissions: list[tuple], qtypes: dict[str, dict]) -> list[list]:
    """按题汇总；`counts` 口径：选项题 `A:3|B:2`，填空题 `TCP:5`。"""
    per_qid: dict[str, dict] = {}
    for qid, student_id, answer, is_correct, _submit_ts, _seq, score in submissions:
        entry = per_qid.setdefault(
            qid, {"students": set(), "counts": {}, "correct": 0, "score_sum": 0.0}
        )
        if student_id in entry["students"]:
            continue
        entry["students"].add(student_id)
        entry["correct"] += int(is_correct or 0)
        entry["score_sum"] += _row_score(score, is_correct)

        qtype = qtypes.get(qid, {}).get("qtype", "")
        if qtype == "fill":
            text = str(answer).strip()
            entry["counts"][text] = entry["counts"].get(text, 0) + 1
        else:
            picks = [str(item) for item in answer] if isinstance(answer, list) else [str(answer)]
            for key in picks:
                entry["counts"][key] = entry["counts"].get(key, 0) + 1

    rows: list[list] = []
    for qid in sorted(per_qid):
        entry = per_qid[qid]
        submitted = len(entry["students"])
        total = sum(entry["counts"].values())
        correct = entry["correct"]
        rate = round(correct / submitted, 2) if submitted else 0
        avg_score = round(entry["score_sum"] / submitted, 3) if submitted else 0.0
        counts_text = "|".join(f"{key}:{value}" for key, value in sorted(entry["counts"].items()))
        meta = qtypes.get(qid, {})
        rows.append(
            [
                safe_cell(qid),
                safe_cell(meta.get("qtype", "")),
                safe_cell(meta.get("stem", "")),
                submitted,
                total,
                correct,
                f"{rate:.2f}",
                safe_cell(counts_text),
                f"{avg_score:.3f}",
            ]
        )
    return rows


def _row_score(score, is_correct) -> float:
    """得分列缺失（旧库）时回退为 0/1，保证历史数据与旧版本一致。"""
    if score is None:
        return float(int(is_correct or 0))
    try:
        return max(0.0, min(1.0, float(score)))
    except (TypeError, ValueError):
        return float(int(is_correct or 0))


def build_student_rows(submissions: list[tuple], nicknames: dict[str, str]) -> list[list]:
    """按学生汇总：总分/均分 + 错题清单（`is_correct=0`；历史 NULL 不计入错题）。"""
    per_student: dict[str, dict] = {}
    for qid, student_id, _answer, is_correct, _submit_ts, _seq, score in submissions:
        entry = per_student.setdefault(
            student_id, {"submitted": 0, "correct": 0, "score_sum": 0.0, "wrong": set()}
        )
        entry["submitted"] += 1
        entry["correct"] += int(is_correct or 0)
        entry["score_sum"] += _row_score(score, is_correct)
        if is_correct == 0:
            entry["wrong"].add(str(qid))

    rows: list[list] = []
    for student_id in sorted(per_student):
        entry = per_student[student_id]
        submitted = entry["submitted"]
        avg_score = round(entry["score_sum"] / submitted, 3) if submitted else 0.0
        rows.append(
            [
                safe_cell(student_id),
                safe_cell(nicknames.get(student_id, "")),
                submitted,
                entry["correct"],
                f"{round(entry['score_sum'], 3):.3f}",
                f"{avg_score:.3f}",
                safe_cell(",".join(sorted(entry["wrong"]))),
                len(entry["wrong"]),
            ]
        )
    return rows


def export_all(
    db_path: str | Path,
    room_id: str,
    out_dir: str | Path,
    config_path: str | Path | None = None,
) -> dict:
    out = Path(out_dir)
    conn = _connect_ro(db_path)
    if conn is None:
        # B3：库不存在/不可读不能导出成「0 行报告」冒充成功
        raise FileNotFoundError(f"数据库不存在或不可读：{db_path}")
    try:
        submissions, nicknames = collect_rows(conn, room_id)
    finally:
        conn.close()

    # 读数据成功后再创建输出目录：失败时不在磁盘上留下任何空目录/空文件
    out.mkdir(parents=True, exist_ok=True)
    sub_path = out / "submissions.csv"
    qtypes = load_qtypes(config_path)
    with open(sub_path, "w", encoding="utf-8-sig", newline="") as fp:
        writer = csv.writer(fp, lineterminator="\r\n")
        writer.writerow(SUBMISSION_COLUMNS)
        for qid, student_id, answer, is_correct, submit_ts, seq, score in submissions:
            writer.writerow(
                [
                    room_id,
                    safe_cell(qid),
                    safe_cell(qtypes.get(qid, {}).get("qtype", "")),
                    safe_cell(student_id),
                    safe_cell(nicknames.get(student_id, "")),
                    safe_cell(format_answer(answer)),
                    "" if is_correct is None else int(is_correct),
                    submit_ts,
                    seq,
                    "" if score is None else f"{_row_score(score, is_correct):.3f}",
                ]
            )

    summary_rows = build_summary_rows(submissions, qtypes)
    sum_path = out / "summary.csv"
    with open(sum_path, "w", encoding="utf-8-sig", newline="") as fp:
        writer = csv.writer(fp, lineterminator="\r\n")
        writer.writerow(SUMMARY_COLUMNS)
        writer.writerows(summary_rows)

    student_rows = build_student_rows(submissions, nicknames)
    student_path = out / "students.csv"
    with open(student_path, "w", encoding="utf-8-sig", newline="") as fp:
        writer = csv.writer(fp, lineterminator="\r\n")
        writer.writerow(STUDENT_COLUMNS)
        writer.writerows(student_rows)

    return {
        "submissions": len(submissions),
        "questions": len(summary_rows),
        "students": len(student_rows),
        "submissions_csv": str(sub_path),
        "summary_csv": str(sum_path),
        "students_csv": str(student_path),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ClassLive CSV 只读导出")
    parser.add_argument("--db", default=str(ROOT / "data" / "classlive.db"), help="SQLite 路径")
    parser.add_argument("--room", default="demo-room", help="房间标识")
    parser.add_argument("--config", default=str(ROOT / "config.json"), help="config.json（取 qtype/stem）")
    parser.add_argument("--out", default=str(ROOT / "reports"), help="输出目录")
    args = parser.parse_args(argv)

    try:
        result = export_all(args.db, args.room, args.out, args.config)
    except (sqlite3.Error, OSError) as exc:
        print(f"EXPORT failed: {exc}", file=sys.stderr)
        return 1
    print(
        "EXPORT ok submissions=%d questions=%d students=%d -> %s, %s, %s"
        % (
            result["submissions"],
            result["questions"],
            result["students"],
            result["submissions_csv"],
            result["summary_csv"],
            result["students_csv"],
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
