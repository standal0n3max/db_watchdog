"""CLI сборщика и benchmark: каждая команда разбирается и имеет обработчик."""

from __future__ import annotations

import subprocess
import sys
import unittest

from db_pipeline.__main__ import main as harvest_main
from db_pipeline.benchmark.__main__ import build_parser


BENCHMARK_COMMANDS: tuple[tuple[str, list[str]], ...] = (
    ("convert", []),
    ("validate", []),
    ("doctor", ["--no-probe"]),
    ("build", []),
    ("run", ["abc123abc123"]),
    ("smoke", []),
    ("probe", []),
    ("graph-build", []),
    ("graph-coverage", []),
    ("graph-split", []),
    ("graph-leak-audit", []),
    ("graph-canary", []),
    ("pairwise", []),
    ("map-run", []),
    ("spec-audit", []),
    ("eval", []),
    ("causes", []),
    ("graph-briefing-audit", []),
    ("trace-dump", []),
    ("release", []),
    ("release-verify", ["--target", "data/releases/0.1.0"]),
)


class BenchmarkCliTests(unittest.TestCase):
    def test_every_command_parses_and_has_handler(self) -> None:
        parser = build_parser()
        for command, extra in BENCHMARK_COMMANDS:
            args = parser.parse_args([command, *extra])
            self.assertEqual(args.command, command)
            self.assertTrue(callable(args.handler), command)


class HarvestCliTests(unittest.TestCase):
    def test_harvest_help_lists_core_flags(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "db_pipeline", "--help"],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0)
        for flag in ("--core", "--harvest", "--scan", "--accept", "--oracle-budget", "--reverify"):
            self.assertIn(flag, result.stdout)
        self.assertTrue(callable(harvest_main))


if __name__ == "__main__":
    unittest.main()
