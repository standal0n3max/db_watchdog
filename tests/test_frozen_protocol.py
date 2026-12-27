"""Замороженный протокол holdout-frozen-r1: хэши конфигов, слоты и промпты.

Тест пишется до правок среза. При расхождении хэша откатывается коммит, эталон
не подгоняется. Docker, сеть и ``.env`` не нужны. Если рядом лежит ``data/``,
дополнительно сверяются 279 bare-промптов и ITT 169/176 по сохранённым записям.
"""

from __future__ import annotations

import hashlib
import json
import unittest
from pathlib import Path
from typing import cast

from db_pipeline.benchmark import eval as eval_module
from db_pipeline.benchmark import opencode, pairwise, runner
from db_pipeline.benchmark.graph import split as split_module
from db_pipeline.paths import project_root

EXPERIMENT = "holdout-frozen-r1-2026-11-14"
MODEL = "deepseek/deepseek-v4-flash"
PROVIDER = "pgpro"
HOLDOUT_SHA256 = "482fe7e8992835c3173a0e226ae364a2f348a85074634579229575c19a8a4436"
BARE_CONFIG_SHA256 = "f489d7ef7b7740dc8f1fba06ad6999e51b5a848a29c3b0d1ca66f4efa7a52dd0"
GRAPH_CONFIG_SHA256 = "edc046bcbc89e050652247dd01886f3086d3ac740291812563a41d2a8c3aae28"
PLAN_SHA256 = "67b34dea76127657a5c9c0ad7e28631ea51ca98611b08e3a1af0f8d7e0cf631e"
GRAPH_SHA256 = "d6f3e631a497f0b4d37f726dbe9fcdb0a598e77c34aa4267e95bdf7ccbbe1602"
IMAGE_IDS = {
    "gateway": "sha256:9cc64224cc1deeb2791a7173bbf503edd633db3eadd0db89cbacee3e609651cb",
    "graph": "sha256:66e217e668a2a39773a9eda50c649d90720803565b81282a2ee1b4005df1b15d",
    "task": "sha256:e249eb85e862e541bf0df67b0124d7bd79700fdf1713ff3865b38becb9afbdd1",
}
FROZEN_MANIFEST: dict[str, object] = {
    "agent_timeout": 1800,
    "context_length": 32768,
    "empty_stop_nudges": 1,
    "experiment_id": EXPERIMENT,
    "gateway_image": "db-pipeline-bench-gateway:local",
    "graph_image": "db-pipeline-graph-postgres:local",
    "image": "db-pipeline-bench-postgres:local",
    "langfuse_project": "diagnostic",
    "langfuse_url": "http://localhost:3100",
    "max_tokens": 8192,
    "model": MODEL,
    "opencode_version": "v1.18.20",
    "openrouter_provider": "deepinfra",
    "provider": PROVIDER,
    "reasoning_max_tokens": 1024,
    "step_limit": 80,
    "temperature": 0.0,
}
DEV_PROMPT_SHA256 = {
    "postgres__d764d61af316": "00647a9c0be0d83f7abf4f72a411374698561c67ba8faf1b3037408e6842d586",
    "postgres__d8444163d22e": "2d758f03ce7ba66c0e75f6e3a82fb0c4b5a619f8bc2746f7096ab95d25183d6a",
    "postgres__96ab9a990eed": "9d76a5c20c36106c045877ae692c24c05b1f87a2eb897f3c4da31c4360d9cb1e",
    "postgres__3b120b1e94dd": "23dbe1e3d6b9f0410e8746bca9b32857b3ae829fcbd540b15935cf3f20f4206e",
    "postgres__9b917a93116e": "ce4c5ef324a85bdf22d11f8dc4c43227269d5de456c5fba830f1118e329c4ba6",
}
FIXTURE = Path(__file__).resolve().parent / "fixtures" / "dev_prompt_tasks.json"


def _prompt_sha256(public: dict[str, object]) -> str:
    text = runner._prompt(public, "bare")  # pyright: ignore[reportPrivateUsage]
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _data_root() -> Path:
    return project_root() / "data"


class FrozenProtocolTests(unittest.TestCase):
    def test_opencode_config_hashes_match_preregistration(self) -> None:
        bare = opencode.build_config("bare", PROVIDER, MODEL)
        graph = opencode.build_config("graph", PROVIDER, MODEL)
        self.assertEqual(opencode.config_sha256(bare), BARE_CONFIG_SHA256)
        self.assertEqual(opencode.config_sha256(graph), GRAPH_CONFIG_SHA256)

    def test_holdout_list_and_slot_plan_are_frozen(self) -> None:
        names = split_module.read_holdout()
        self.assertEqual(len(names), 279)
        self.assertEqual(split_module.holdout_sha256(names), HOLDOUT_SHA256)
        slots = pairwise.build_slots(EXPERIMENT, names, 1)
        self.assertEqual(len(slots), 558)
        self.assertEqual(len({slot.slot_id for slot in slots}), 558)
        core = pairwise.plan_core(
            EXPERIMENT,
            "frozen",
            1,
            "directive",
            names,
            slots,
            FROZEN_MANIFEST,
            GRAPH_SHA256,
            IMAGE_IDS,
        )
        self.assertEqual(pairwise.plan_sha256(core), PLAN_SHA256)

    def test_dev_bare_prompts_match_fixture(self) -> None:
        raw: object = json.loads(FIXTURE.read_text(encoding="utf-8"))
        self.assertIsInstance(raw, dict)
        fixtures = cast("dict[str, object]", raw)
        self.assertEqual(sorted(fixtures), sorted(DEV_PROMPT_SHA256))
        for name, expected in DEV_PROMPT_SHA256.items():
            public = fixtures[name]
            self.assertIsInstance(public, dict)
            digest = _prompt_sha256(cast("dict[str, object]", public))
            self.assertEqual(digest, expected, name)

    def test_saved_holdout_bare_prompts_and_itt_when_data_present(self) -> None:
        tasks_dir = _data_root() / "benchmark" / "postgres" / "tasks"
        runs_dir = _data_root() / "runs"
        if not tasks_dir.is_dir() or not runs_dir.is_dir():
            self.skipTest("нет data/")
        names = split_module.read_holdout()
        records = eval_module.load_records(_data_root(), EXPERIMENT)
        by_key: dict[tuple[str, str], dict[str, object]] = {}
        for item in records:
            by_key[(str(item.get("func") or ""), str(item.get("mode") or ""))] = item
        missing: list[str] = []
        mismatched: list[str] = []
        for name in names:
            path = tasks_dir / f"{name}.json"
            saved_record = by_key.get((name, "bare"))
            if not path.is_file() or saved_record is None:
                missing.append(name)
                continue
            public_raw: object = json.loads(path.read_text(encoding="utf-8"))
            self.assertIsInstance(public_raw, dict)
            digest = _prompt_sha256(cast("dict[str, object]", public_raw))
            saved = str(saved_record.get("agent_prompt_sha256") or "")
            if digest != saved:
                mismatched.append(name)
        self.assertEqual(missing, [])
        self.assertEqual(mismatched, [])
        report = eval_module.build_report(
            _data_root(),
            "holdout",
            repetitions=1,
            experiment_id=EXPERIMENT,
        )
        itt = report["itt"]
        self.assertIsInstance(itt, dict)
        summary = cast("dict[str, object]", itt)
        self.assertEqual(summary["bare_runs"], 279)
        self.assertEqual(summary["graph_runs"], 279)
        bare_pass = sum(
            1
            for record in records
            if record.get("mode") == "bare" and record.get("pass")
        )
        graph_pass = sum(
            1
            for record in records
            if record.get("mode") == "graph" and record.get("pass")
        )
        self.assertEqual(bare_pass, 169)
        self.assertEqual(graph_pass, 176)


if __name__ == "__main__":
    unittest.main()
