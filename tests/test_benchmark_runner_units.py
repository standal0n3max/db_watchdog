"""Единичные проверки runner: тест, интеграция и обрыв по длине.

Docker подменяется: целевой и полный regression возвращают заранее заданный вывод.
"""

from __future__ import annotations

import unittest
from unittest.mock import patch

from db_pipeline.benchmark import opencode, runner


class TruncationTests(unittest.TestCase):
    def test_last_empty_length_generation_is_truncated(self) -> None:
        parsed = opencode.AgentTranscript()
        parsed.generations = [
            opencode.Generation(message_id="a", reason="stop", output_tokens=4),
            opencode.Generation(message_id="b", reason="length", output_tokens=0),
        ]
        self.assertTrue(runner._truncated_by_length(parsed))  # pyright: ignore[reportPrivateUsage]

    def test_nonempty_or_missing_generation_is_not_truncated(self) -> None:
        empty = opencode.AgentTranscript()
        self.assertFalse(runner._truncated_by_length(empty))  # pyright: ignore[reportPrivateUsage]
        parsed = opencode.AgentTranscript()
        parsed.generations = [
            opencode.Generation(message_id="a", reason="length", output_tokens=12)
        ]
        self.assertFalse(runner._truncated_by_length(parsed))  # pyright: ignore[reportPrivateUsage]


class IntegrationTests(unittest.TestCase):
    def test_bare_needs_trace_and_restored_tests(self) -> None:
        record: dict[str, object] = {"langfuse": {"sent": True}}
        phases: dict[str, dict[str, object]] = {"restore": {"ok": True}}
        report = runner._integration(  # pyright: ignore[reportPrivateUsage]
            record, "bare", phases, opencode.AgentTranscript(), [], ""
        )
        self.assertTrue(report["ok"])

    def test_graph_also_needs_briefing_cutoff_and_container(self) -> None:
        record: dict[str, object] = {
            "langfuse": {"sent": True},
            "cutoff": {"ok": True},
            "briefing": {"delivered": True},
        }
        phases: dict[str, dict[str, object]] = {"restore": {"ok": True}}
        report = runner._integration(  # pyright: ignore[reportPrivateUsage]
            record, "graph", phases, opencode.AgentTranscript(), [], "graph-1"
        )
        self.assertTrue(report["ok"])
        broken = dict(record)
        broken["cutoff"] = {"ok": False}
        failed = runner._integration(  # pyright: ignore[reportPrivateUsage]
            broken, "graph", phases, opencode.AgentTranscript(), [], "graph-1"
        )
        self.assertFalse(failed["ok"])


class TargetedTestTests(unittest.TestCase):
    def test_expected_pass_and_clean_regression(self) -> None:
        outputs = [
            (0, "ok 1 int4\n"),
            (0, "ok 1 int4\nAll 1 tests passed.\n"),
        ]

        def fake_check(container_id: str, tests: list[str] | None) -> tuple[int, str]:
            del container_id, tests
            return outputs.pop(0)

        with patch("db_pipeline.benchmark.runner.postgres.check", side_effect=fake_check):
            outcome, target_ok, noregress_ok = runner._test(  # pyright: ignore[reportPrivateUsage]
                "cid", {"expected_tests": ["int4"]}
            )
        self.assertTrue(outcome.ok)
        self.assertTrue(target_ok)
        self.assertTrue(noregress_ok)

    def test_unexpected_failure_breaks_noregress(self) -> None:
        outputs = [
            (0, "ok 1 int4\n"),
            (1, "ok 1 int4\nnot ok 2 union\n"),
        ]

        def fake_check(container_id: str, tests: list[str] | None) -> tuple[int, str]:
            del container_id, tests
            return outputs.pop(0)

        with patch("db_pipeline.benchmark.runner.postgres.check", side_effect=fake_check):
            _outcome, target_ok, noregress_ok = runner._test(  # pyright: ignore[reportPrivateUsage]
                "cid", {"expected_tests": ["int4"]}
            )
        self.assertTrue(target_ok)
        self.assertFalse(noregress_ok)


if __name__ == "__main__":
    unittest.main()
