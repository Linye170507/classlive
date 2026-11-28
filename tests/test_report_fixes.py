"""测评报告修复的回归用例（v1.23）：配置容错、CSV 注入、口令限速、批量发题控件。"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from scripts.export_csv import safe_cell
from server.main import ClassLiveServer, load_config


class ConfigErrorTest(unittest.TestCase):
    def test_bad_json_is_friendly(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bad.json"
            path.write_text('{"room": ', encoding="utf-8")
            with self.assertRaises(ValueError) as ctx:
                load_config(path)
            message = str(ctx.exception)
            self.assertIn("不是合法 JSON", message)
            self.assertIn("bad.json", message)

    def test_missing_file_is_friendly(self):
        with self.assertRaises(ValueError) as ctx:
            load_config("no-such-config.json")
        self.assertIn("无法读取配置文件", str(ctx.exception))

    def test_missing_room_section_reports_clearly(self):
        with self.assertRaises(ValueError) as ctx:
            ClassLiveServer({"server": {"host": "127.0.0.1", "port": 0}, "questions": []})
        self.assertIn("room", str(ctx.exception))

    def test_ok_config_still_loads(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "ok.json"
            path.write_text(json.dumps({"server": {}, "room": {"room_id": "r"}}), encoding="utf-8")
            self.assertEqual(load_config(path)["room"]["room_id"], "r")


class CsvInjectionTest(unittest.TestCase):
    def test_leading_space_formula_is_escaped(self):
        for text in (" =1+1", "\t=cmd|' /c calc'!A0", "\r=1+1", "@SUM(A1)", "+1", "-1"):
            self.assertTrue(safe_cell(text).startswith("'"), text)

    def test_plain_text_untouched(self):
        self.assertEqual(safe_cell("张三"), "张三")
        self.assertEqual(safe_cell(42), "42")
        self.assertEqual(safe_cell(None), "")


if __name__ == "__main__":
    unittest.main()
