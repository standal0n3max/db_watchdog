"""Журнал решений: шапка пишется один раз, запись дописывается."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from db_pipeline.decisions import append_decision, ensure_decisions


class DecisionJournalTests(unittest.TestCase):
    def test_header_is_not_overwritten_and_note_is_appended(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ensure_decisions(root)
            path = root / "decisions.md"
            first = path.read_text(encoding="utf-8")
            self.assertIn("# Решения реализации", first)
            self.assertNotIn("OpenCode запускается процессом рядом с контейнером", first)
            path.write_text(first + "ручная пометка\n", encoding="utf-8")
            ensure_decisions(root)
            self.assertIn("ручная пометка", path.read_text(encoding="utf-8"))
            append_decision(root, "оракул принял задачу")
            text = path.read_text(encoding="utf-8")
            self.assertIn("ручная пометка", text)
            self.assertIn("оракул принял задачу", text)


if __name__ == "__main__":
    unittest.main()
