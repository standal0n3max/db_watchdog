"""map-run: чередование рук, отказ holdout, resume и ошибка слота."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from db_pipeline.benchmark import map_batch
from db_pipeline.benchmark.config import load_config
from db_pipeline.errors import PipelineError


DEV = "postgres__aaaaaaaaaaaa"
TUNE = "postgres__bbbbbbbbbbbb"
HOLD = "postgres__cccccccccccc"


class MapBatchTests(unittest.TestCase):
    def setUp(self) -> None:
        self._saved = os.environ.get("BENCH_EXPERIMENT_ID")
        os.environ["BENCH_EXPERIMENT_ID"] = "map-test"

    def tearDown(self) -> None:
        if self._saved is None:
            os.environ.pop("BENCH_EXPERIMENT_ID", None)
        else:
            os.environ["BENCH_EXPERIMENT_ID"] = self._saved

    def test_even_task_starts_without_change_map(self) -> None:
        slots = map_batch.build_slots([DEV, TUNE])
        self.assertEqual(
            [(slot.task, slot.arm) for slot in slots],
            [
                (DEV, "current"),
                (DEV, "typed"),
                (TUNE, "typed"),
                (TUNE, "current"),
            ],
        )

    def test_holdout_task_is_rejected(self) -> None:
        split = {"dev": [DEV], "tune": [TUNE], "holdout": [HOLD]}
        with patch("db_pipeline.benchmark.map_batch.split_module.derive_split", return_value=split):
            with self.assertRaises(PipelineError):
                map_batch.resolve_names([HOLD], None)

    def test_resume_skips_done_slot_and_error_does_not_stop_batch(self) -> None:
        calls: list[tuple[str, bool]] = []

        def fake_run(name: str, **kwargs: object) -> dict[str, object]:
            include = bool(kwargs.get("include_change_map"))
            calls.append((name, include))
            if name == DEV and include:
                raise RuntimeError("slot failed")
            return {"pass": True, "trace_id": "t", "first_edit_step": 1}

        with tempfile.TemporaryDirectory() as tmp:
            data = Path(tmp)
            cfg = load_config()
            with (
                patch("db_pipeline.benchmark.map_batch.smoke_session.open_session", return_value=object()),
                patch(
                    "db_pipeline.benchmark.map_batch.smoke_session.close_session",
                    return_value={"ok": True},
                ),
                patch("db_pipeline.benchmark.map_batch.runner.run_one", side_effect=fake_run),
            ):
                first = map_batch.run_batch(data, "unit", False, cfg=cfg, names=[DEV, TUNE])
                self.assertEqual(len(calls), 4)
                slots = first["slots"]
                self.assertIsInstance(slots, list)
                resumed_calls_before = len(calls)
                second = map_batch.run_batch(data, "unit", True, cfg=cfg, names=[DEV, TUNE])
            self.assertEqual(len(calls), resumed_calls_before + 1)
            summary = second["summary"]
            self.assertIsInstance(summary, dict)


if __name__ == "__main__":
    unittest.main()
