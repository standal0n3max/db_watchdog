"""MCP-сервер графа: восемь имён из registry и отказ по head_sha."""

from __future__ import annotations

import asyncio
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from mcp.server.mcpserver import MCPServer

from db_pipeline.benchmark.graph import gitgraph, server, view
from db_pipeline.benchmark.graph.registry import TOOL_NAMES


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip()


class GraphServerTests(unittest.TestCase):
    def test_registers_exactly_the_registry_names(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="graph-server-"))
        repo = root / "repo"
        repo.mkdir()
        _git(repo, "init")
        _git(repo, "config", "user.email", "t@example.com")
        _git(repo, "config", "user.name", "tester")
        source = repo / "src" / "backend"
        source.mkdir(parents=True)
        (source / "x.c").write_text("int\nhelper(void)\n{\n\treturn 1;\n}\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "base")
        base = _git(repo, "rev-parse", "HEAD")
        (source / "x.c").write_text("int\nhelper(void)\n{\n\treturn 2;\n}\n", encoding="utf-8")
        _git(repo, "add", ".")
        _git(repo, "commit", "-m", "head")
        head = _git(repo, "rev-parse", "HEAD")
        db = root / "graph.sqlite"
        gitgraph.build(db=db, repo=repo, bases=[base])
        opened = view.open_view(db, base, head)
        try:
            mcp = MCPServer("postgres-graph")
            server._register(mcp, opened)  # pyright: ignore[reportPrivateUsage]
            tools = asyncio.run(mcp.list_tools())
            names = tuple(sorted(tool.name for tool in tools))
            self.assertEqual(names, TOOL_NAMES)
            self.assertEqual(len(names), 8)
            payload = view.read_versioned_source(opened, head, "src/backend/x.c")
            self.assertEqual(payload.get("reason"), "outside_cutoff")
            text = view.compact_text(payload)
            loaded: object = json.loads(text)
            self.assertIsInstance(loaded, dict)
        finally:
            view.close_view(opened)


if __name__ == "__main__":
    unittest.main()
