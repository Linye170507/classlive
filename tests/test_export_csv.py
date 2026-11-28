"""A4 验收：CSV 只读导出 4 条（对应 W5 方案 §5.2）。

覆盖：表头与行数、多选 `A,C` 口径、填空含逗号/引号的 CSV 转义、空库只写表头。
被测对象是真实脚本 `scripts/export_csv.py`（只读连接 + config 映射 + csv 写出）。
"""

from __future__ import annotations

import csv
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

from server.store import Store

ROOM = "demo-room"
SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "export_csv.py"


def _load_export_module():
    """scripts/ 无包结构，按文件路径动态加载，避免依赖 sys.path 命名空间包。"""
    spec = importlib.util.spec_from_file_location("export_csv_under_test", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


export_csv = _load_export_module()


def read_csv(path: Path) -> list[list[str]]:
    with open(path, encoding="utf-8-sig", newline="") as fp:
        return list(csv.reader(fp))


class ExportCsvTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db_path = self.root / "test.db"
        self.out_dir = self.root / "reports"
        self.config_path = self.root / "config.json"
        self.config_path.write_text(
            json.dumps(
                {
                    "questions": [
                        {"qid": "Q1", "stem": "单选题", "qtype": "single"},
                        {"qid": "Q4", "stem": "多选题", "qtype": "multi"},
                        {"qid": "Q5", "stem": "填空题", "qtype": "fill"},
                    ]
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        self.store = Store(self.db_path)

    def tearDown(self):
        self.store.close()
        self._tmp.cleanup()

    # ------------------------------------------------------------------ helpers
    def _seed(self, qid: str, student_id: str, answer, is_correct: bool, seq: int) -> None:
        self.store.touch_student(ROOM, student_id, f"学生{student_id}", 1000, 1000)
        self.store.insert_submission(
            ROOM, qid, student_id, answer, f"n-{qid}-{student_id}", 1000, seq, is_correct=is_correct
        )

    # ------------------------------------------------------------------ cases
    def test_headers_and_row_counts(self):
        self._seed("Q1", "s01", "A", True, 1)
        self._seed("Q1", "s02", "B", False, 2)
        self._seed("Q4", "s01", ["A", "C"], True, 3)

        result = export_csv.export_all(self.db_path, ROOM, self.out_dir, self.config_path)
        self.assertEqual(result["submissions"], 3)
        self.assertEqual(result["questions"], 2)

        submissions = read_csv(self.out_dir / "submissions.csv")
        self.assertEqual(submissions[0], export_csv.SUBMISSION_COLUMNS)
        self.assertEqual(len(submissions), 4)

        summary = read_csv(self.out_dir / "summary.csv")
        self.assertEqual(summary[0], export_csv.SUMMARY_COLUMNS)
        self.assertEqual(len(summary), 3)

        row_q1 = summary[1]
        self.assertEqual(row_q1[0], "Q1")
        self.assertEqual(row_q1[1], "single")
        self.assertEqual(row_q1[3], "2")  # submitted
        self.assertEqual(row_q1[4], "2")  # total
        self.assertEqual(row_q1[5], "1")  # correct_count
        self.assertEqual(row_q1[6], "0.50")
        self.assertEqual(row_q1[7], "A:1|B:1")

        # CSV 统一 CRLF + utf-8-sig，Excel 双击不乱码
        raw = (self.out_dir / "submissions.csv").read_bytes()
        self.assertTrue(raw.startswith(b"\xef\xbb\xbf"))
        self.assertIn(b"\r\n", raw)

    def test_multi_choice_exported_as_comma_joined(self):
        self._seed("Q4", "s01", ["A", "C"], True, 1)
        export_csv.export_all(self.db_path, ROOM, self.out_dir, self.config_path)

        rows = read_csv(self.out_dir / "submissions.csv")
        self.assertEqual(rows[1][1], "Q4")
        self.assertEqual(rows[1][2], "multi")
        self.assertEqual(rows[1][5], "A,C")

        summary = read_csv(self.out_dir / "summary.csv")
        self.assertEqual(summary[1][4], "2")  # 多选 total 计选项次数
        self.assertEqual(summary[1][7], "A:1|C:1")

    def test_fill_answer_with_comma_and_quote_is_escaped(self):
        answer = 'TCP, "传输控制协议"'
        self._seed("Q5", "s03", answer, True, 1)
        export_csv.export_all(self.db_path, ROOM, self.out_dir, self.config_path)

        rows = read_csv(self.out_dir / "submissions.csv")
        self.assertEqual(rows[1][2], "fill")
        self.assertEqual(rows[1][5], answer)

        raw = (self.out_dir / "submissions.csv").read_text(encoding="utf-8-sig")
        self.assertIn('"TCP, ""传输控制协议"""', raw)

    def test_empty_room_writes_headers_only(self):
        export_csv.export_all(self.db_path, ROOM, self.out_dir, self.config_path)

        submissions = read_csv(self.out_dir / "submissions.csv")
        summary = read_csv(self.out_dir / "summary.csv")
        self.assertEqual(submissions, [export_csv.SUBMISSION_COLUMNS])
        self.assertEqual(summary, [export_csv.SUMMARY_COLUMNS])


if __name__ == "__main__":
    unittest.main()
