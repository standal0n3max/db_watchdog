"""Типизированный граф: extractors, ChangeMap и сравнение рук без модели."""

from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from db_pipeline.benchmark.graph import ablation, briefing, change, gitgraph, retrieval, view
from db_pipeline.benchmark.graph.extract_c import extract_c
from db_pipeline.benchmark.graph.extract_proc import extract_proc
from db_pipeline.benchmark.graph.extract_surfaces import extract_file
from db_pipeline.benchmark.graph.facts import EDGE_RELS
from db_pipeline.benchmark.graph.registry import TOOL_NAMES
from db_pipeline.benchmark.graph.symbols import is_index_path
from db_pipeline.benchmark.runner import MCP_TOOL_NAMES


class ExtractorTests(unittest.TestCase):
    def test_direct_call_is_resolved_and_palloc_is_skipped(self) -> None:
        lines = [
            '#include "keep.h"',
            "struct Box { int n; };",
            "static int helper(struct Box *box);",
            "int",
            "helper(struct Box *box)",
            "{",
            "\treturn box->n;",
            "}",
            "int",
            "do_thing(void)",
            "{",
            "\tpalloc(1);",
            "\tmystery(1);",
            "\treturn helper(0);",
            "}",
        ]
        _units, edges = extract_c("src/backend/x.c", lines)
        calls = [edge for edge in edges if edge.rel == "CALLS" and edge.dst_name == "helper"]
        self.assertTrue(calls)
        self.assertEqual(calls[0].resolved, 1)
        self.assertGreaterEqual(calls[0].confidence, 0.95)
        self.assertFalse(any(edge.dst_name == "palloc" for edge in edges))
        self.assertFalse(any(edge.dst_name == "mystery" for edge in edges))
        includes = [edge for edge in edges if edge.rel == "INCLUDES"]
        self.assertEqual(includes[0].resolved, 0)
        self.assertEqual(includes[0].dst_name, "keep.h")

    def test_three_hundred_includes_stay_precise(self) -> None:
        lines = [f'#include "h{index}.h"' for index in range(300)]
        _units, edges = extract_c("src/include/x.h", lines)
        high = [edge for edge in edges if edge.rel == "INCLUDES" and edge.confidence >= 0.9]
        gold = {("INCLUDES", "src/include/x.h", f"h{index}.h") for index in range(300)}
        predicted = {(edge.rel, edge.src_name, edge.dst_name) for edge in high}
        self.assertEqual(len(predicted), 300)
        precision = sum(1 for item in predicted if item in gold) / len(predicted)
        self.assertGreaterEqual(precision, 0.95)
        self.assertEqual(predicted, gold)

    def test_pg_proc_registers_prosrc(self) -> None:
        text = (
            "{ oid => '1242', proname => 'boolin', prosrc => 'boolin', "
            "provolatile => 'i', proargtypes => 'cstring', prorettype => 'bool' },\n"
        )
        units, edges = extract_proc("src/include/catalog/pg_proc.dat", text)
        names = {item.name for item in units}
        self.assertIn("boolin", names)
        registers = [edge for edge in edges if edge.rel == "REGISTERS"]
        self.assertEqual(registers[0].dst_name, "boolin")
        self.assertEqual(registers[0].resolved, 1)
        self.assertIn("provolatile=i", units[1].detail)

    def test_surfaces_cover_catalog_grammar_guc_build_and_schedule(self) -> None:
        operator = "{ oprname => 'plus', oprcode => 'int4pl' },\n"
        _units, edges = extract_file("src/include/catalog/pg_operator.dat", operator)
        self.assertTrue(any(edge.rel == "USES_CATALOG" for edge in edges))
        _units, rules = extract_file("src/backend/parser/gram.y", "expr:\n")
        self.assertTrue(any(edge.rel == "IMPLEMENTS_GRAMMAR" for edge in rules))
        _units, gucs = extract_file(
            "src/backend/utils/misc/guc.c",
            'DefineCustomBoolVariable("enable_foo", NULL);\n',
        )
        self.assertTrue(any(item.kind == "GUC" for item in _units))
        self.assertTrue(gucs)
        _units, built = extract_file(
            "src/backend/access/Makefile",
            "OBJS = heapam.o\n",
        )
        self.assertTrue(any(edge.rel == "BUILT_IN" for edge in built))
        self.assertTrue(any(edge.rel == "DEPENDS_ON_BUILD_TARGET" for edge in built))
        _units, schedule = extract_file(
            "src/test/regress/parallel_schedule",
            "test: sqljson\n",
        )
        self.assertTrue(any(edge.rel == "TESTED_BY_STATIC" for edge in schedule))
        self.assertNotIn("CO_CHANGES", EDGE_RELS)
        _units, calls = extract_file(
            "src/backend/parser/gram.y",
            "expr:\n\t\t\t\t{ $$ = makeJsonIsPredicate($1); }\n",
        )
        linked = [edge for edge in calls if edge.rel == "CALLS" and edge.dst_name == "makeJsonIsPredicate"]
        self.assertEqual(len(linked), 1)
        self.assertEqual(linked[0].dst_kind, "Function")
        _units, exposed = extract_file(
            "doc/src/sgml/func/func-admin.sgml",
            "<function>current_setting</function>\n",
        )
        self.assertTrue(
            any(edge.rel == "EXPOSES" and edge.dst_name == "current_setting" for edge in exposed)
        )
        self.assertTrue(is_index_path("src/tools/pgindent/typedefs.list"))
        self.assertTrue(is_index_path("doc/src/sgml/func/func-admin.sgml"))
        self.assertFalse(is_index_path("doc/src/sgml/datatype.sgml"))

    def test_registry_is_the_only_tool_list(self) -> None:
        self.assertEqual(TOOL_NAMES, tuple(sorted(TOOL_NAMES)))
        self.assertEqual(MCP_TOOL_NAMES, frozenset(TOOL_NAMES))
        self.assertIn("characterize_change", TOOL_NAMES)


class ChangeMapTests(unittest.TestCase):
    def test_plan_keeps_only_paths_at_base(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="changemap-"))
        repo = root / "repo"
        repo.mkdir()
        subprocess.run(["git", "-C", str(repo), "init"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "tester"], check=True)
        source = repo / "src" / "backend"
        source.mkdir(parents=True)
        (source / "x.c").write_text(
            "int\ndo_thing(void)\n{\n\treturn helper();\n}\n"
            "int\nhelper(void)\n{\n\treturn 1;\n}\n",
            encoding="utf-8",
        )
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "add do_thing"], check=True)
        base = subprocess.run(
            ["git", "-C", str(repo), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        db = root / "graph.sqlite"
        gitgraph.build(db=db, repo=repo, bases=[base])
        opened = view.open_view(db, base, "")
        try:
            payload = change.characterize_change(opened, "Fix do_thing in the backend.")
            paths = payload.get("candidate_paths")
            self.assertIsInstance(paths, list)
            self.assertIn("src/backend/x.c", paths)
            plan = payload.get("plan")
            self.assertIsInstance(plan, dict)
            assert isinstance(plan, dict)
            files = plan["files"]
            self.assertIsInstance(files, list)
            assert isinstance(files, list)
            self.assertTrue(all(item["path"] == "src/backend/x.c" for item in files if isinstance(item, dict)))
            text = json.dumps(payload)
            self.assertIn("c-h", text)
            self.assertIn(base[:12], text)
            public = {
                "goal": "Fix do_thing in the backend.",
                "contract": [],
                "graded_by": [],
            }
            without = briefing.build_briefing(opened, public, include_change_map=False)
            with_map = briefing.build_briefing(opened, public, include_change_map=True)
            self.assertNotIn("change_map", without.text)
            self.assertIn("change_map", with_map.text)
        finally:
            view.close_view(opened)

    def test_word_seed_and_catalog_paths(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="changemap-words-"))
        repo = root / "repo"
        repo.mkdir()
        subprocess.run(["git", "-C", str(repo), "init"], check=True, capture_output=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@example.com"], check=True)
        subprocess.run(["git", "-C", str(repo), "config", "user.name", "tester"], check=True)
        encode = repo / "src" / "backend" / "utils" / "adt"
        encode.mkdir(parents=True)
        (encode / "encode.c").write_text(
            "int\npg_base64_encode(void)\n{\n\treturn 1;\n}\n",
            encoding="utf-8",
        )
        catalog = repo / "src" / "include" / "catalog"
        catalog.mkdir(parents=True)
        (catalog / "pg_subscription.h").write_text("/* pg_subscription */\n", encoding="utf-8")
        (catalog / "catversion.h").write_text("#define CATALOG_VERSION_NO 1\n", encoding="utf-8")
        views = repo / "src" / "backend" / "catalog"
        views.mkdir(parents=True)
        (views / "system_views.sql").write_text("CREATE VIEW pg_subscription AS SELECT 1;\n", encoding="utf-8")
        typedefs = repo / "src" / "tools" / "pgindent"
        typedefs.mkdir(parents=True)
        (typedefs / "typedefs.list").write_text("pg_ndistinct\n", encoding="utf-8")
        (catalog / "pg_type.dat").write_text(
            "{ oid => '1', typname => 'pg_ndistinct' },\n",
            encoding="utf-8",
        )
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(["git", "-C", str(repo), "commit", "-m", "seed"], check=True)
        base = subprocess.run(
            ["git", "-C", str(repo), "rev-parse", "HEAD"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        db = root / "graph.sqlite"
        gitgraph.build(db=db, repo=repo, bases=[base])
        opened = view.open_view(db, base, "")
        try:
            base64 = change.characterize_change(opened, "Fix truncation rules for base64 encoding")
            paths = base64.get("candidate_paths")
            self.assertIsInstance(paths, list)
            self.assertIn("src/backend/utils/adt/encode.c", paths)
            catalog_map = change.characterize_change(
                opened,
                "Fix pg_subscription column privileges\n\nBump catalog version.",
            )
            catalog_paths = catalog_map.get("candidate_paths")
            self.assertIsInstance(catalog_paths, list)
            assert isinstance(catalog_paths, list)
            self.assertIn("src/backend/catalog/system_views.sql", catalog_paths)
            self.assertIn("src/include/catalog/catversion.h", catalog_paths)
            self.assertIn("src/include/catalog/pg_subscription.h", catalog_paths)
            typed = change.characterize_change(opened, "Add input function for data type pg_ndistinct")
            typed_paths = typed.get("candidate_paths")
            self.assertIsInstance(typed_paths, list)
            self.assertIn("src/tools/pgindent/typedefs.list", typed_paths)
        finally:
            view.close_view(opened)


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip()


def _init(repo: Path) -> None:
    repo.mkdir()
    _git(repo, "init")
    _git(repo, "config", "user.email", "t@example.com")
    _git(repo, "config", "user.name", "tester")


def _commit(repo: Path, message: str) -> None:
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", message)


def _open(repo: Path) -> tuple[view.GraphView, Path]:
    _commit(repo, "base")
    base = _git(repo, "rev-parse", "HEAD")
    root = repo.parent
    db = root / "graph.sqlite"
    gitgraph.build(db=db, repo=repo, bases=[base])
    return view.open_view(db, base, ""), db


class ExactAnchorTests(unittest.TestCase):
    def test_named_file_outranks_foreign_word(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="anchor-file-"))
        repo = root / "repo"
        _init(repo)
        stats = repo / "src" / "backend" / "statistics"
        stats.mkdir(parents=True)
        (stats / "extended_stats_funcs.c").write_text(
            "void\nstatext_import(void)\n{\n\treturn;\n}\n",
            encoding="utf-8",
        )
        seg = repo / "contrib" / "seg"
        seg.mkdir(parents=True)
        (seg / "seg.c").write_text(
            "void\nrestore(void)\n{\n\treturn;\n}\n",
            encoding="utf-8",
        )
        opened, _db = _open(repo)
        try:
            goal = (
                "Simplify log messages in extended_stats_funcs.c and no_such_file.c.\n"
                "could not restore extended statistics"
            )
            payload = change.characterize_change(opened, goal, [])
            lines = change.briefing_lines(payload)
            self.assertGreater(len(lines), 0)
            self.assertIn("extended_stats_funcs.c", lines[0])
            self.assertNotIn("contrib/seg/seg.c", lines[0])
            text = "\n".join(lines)
            self.assertNotIn("no_such_file.c", text)
            public = {"goal": goal, "contract": [], "graded_by": []}
            brief = briefing.build_briefing(opened, public, include_change_map=True)
            change_at = brief.text.split("change_map", 1)[1]
            first = next(line for line in change_at.splitlines() if line.startswith("- "))
            self.assertIn("extended_stats_funcs.c", first)
        finally:
            view.close_view(opened)

    def test_exact_command_outranks_neighbor(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="anchor-cmd-"))
        repo = root / "repo"
        _init(repo)
        commands = repo / "src" / "backend" / "commands"
        commands.mkdir(parents=True)
        (commands / "subscriptioncmds.c").write_text(
            "void\nAlterSubscription(void)\n{\n\treturn;\n}\n\n"
            "void\nDropSubscription(void)\n{\n\tpalloc(1);\n}\n",
            encoding="utf-8",
        )
        catalog = repo / "src" / "include" / "catalog"
        catalog.mkdir(parents=True)
        (catalog / "pg_proc.dat").write_text(
            "{ oid => '1', proname => 'drop_subscription', prosrc => 'DropSubscription' },\n",
            encoding="utf-8",
        )
        opened, _db = _open(repo)
        try:
            goal = "Avoid errors during DROP SUBSCRIPTION when slot_name is NONE. MissingFunc stays out."
            payload = change.characterize_change(opened, goal, [])
            units = payload.get("candidate_units")
            self.assertIsInstance(units, list)
            assert isinstance(units, list)
            self.assertGreater(len(units), 0)
            first = units[0]
            assert isinstance(first, dict)
            self.assertEqual(first.get("name"), "DropSubscription")
            names = [item.get("name") for item in units if isinstance(item, dict)]
            self.assertNotIn("palloc", names)
            self.assertNotIn("MissingFunc", names)
            neighbor = next(
                item
                for item in units
                if isinstance(item, dict) and item.get("name") == "AlterSubscription"
            )
            self.assertEqual(neighbor.get("reason"), "neighbor")
            self.assertGreater(names.index("AlterSubscription"), 0)
            paths = payload.get("candidate_paths")
            self.assertIsInstance(paths, list)
            self.assertIn("src/include/catalog/pg_proc.dat", paths)
            found = view.find_code_symbols(opened, "DROP SUBSCRIPTION")
            rows = found.get("results")
            assert isinstance(rows, list)
            assert isinstance(rows[0], dict)
            self.assertEqual(rows[0].get("name"), "DropSubscription")
            loose = view.find_code_symbols(opened, "Subscription")
            loose_rows = loose.get("results")
            assert isinstance(loose_rows, list)
            self.assertGreater(len(loose_rows), 1)
            self.assertTrue(
                all(isinstance(item, dict) and item.get("match") == "ambiguous" for item in loose_rows)
            )
        finally:
            view.close_view(opened)

    def test_same_stem_outranks_heavier_catalog_file(self) -> None:
        root = Path(tempfile.mkdtemp(prefix="anchor-tid-"))
        repo = root / "repo"
        _init(repo)
        sql = repo / "src" / "test" / "regress" / "sql"
        expected = repo / "src" / "test" / "regress" / "expected"
        backend = repo / "src" / "backend" / "utils" / "adt"
        catalog = repo / "src" / "include" / "catalog"
        sql.mkdir(parents=True)
        expected.mkdir(parents=True)
        backend.mkdir(parents=True)
        catalog.mkdir(parents=True)
        tid_sql = sql / "tid.sql"
        sanity = expected / "opr_sanity.out"
        tid_c = backend / "tid.c"
        other = backend / "other.c"
        catversion = catalog / "catversion.h"
        tid_sql.write_text("SELECT 1;\n", encoding="utf-8")
        sanity.write_text("ok\n", encoding="utf-8")
        catversion.write_text("#define CATALOG_VERSION_NO 1\n", encoding="utf-8")
        _commit(repo, "tests and catalog")
        catversion.write_text("#define CATALOG_VERSION_NO 2\n", encoding="utf-8")
        sanity.write_text("ok 2\n", encoding="utf-8")
        tid_sql.write_text("SELECT 2;\n", encoding="utf-8")
        _commit(repo, "catalog moves again")
        catversion.write_text("#define CATALOG_VERSION_NO 3\n", encoding="utf-8")
        sanity.write_text("ok 3\n", encoding="utf-8")
        _commit(repo, "sanity and catalog")
        tid_sql.write_text("SELECT 3;\n", encoding="utf-8")
        tid_c.write_text("void\ntid_in(void)\n{\n\treturn;\n}\n", encoding="utf-8")
        other.write_text("void\nother_fn(void)\n{\n\treturn;\n}\n", encoding="utf-8")
        opened, _db = _open(repo)
        try:
            payload = view.tests_to_code(opened, "src/test/regress/sql/tid.sql")
            rows = payload.get("results")
            assert isinstance(rows, list)
            code_paths = [str(item["code_path"]) for item in rows if isinstance(item, dict)]
            self.assertEqual(code_paths[0], "src/backend/utils/adt/tid.c")
            weights = {
                str(item["code_path"]): float(item["weight"])
                for item in rows
                if isinstance(item, dict)
            }
            self.assertLess(weights["src/backend/utils/adt/tid.c"], weights["src/include/catalog/catversion.h"])
            public = {
                "goal": "Add tid accessors",
                "contract": [],
                "graded_by": [
                    "src/test/regress/expected/opr_sanity.out",
                    "src/test/regress/sql/tid.sql",
                ],
            }
            brief = briefing.build_briefing(opened, public, include_change_map=False)
            body = brief.text.split("symbols", 1)[0]
            first = next(line for line in body.splitlines() if line.startswith("- "))
            self.assertIn("tid.c", first)
            self.assertIn("catversion.h", body)
            self.assertIn("weight=", body)
        finally:
            view.close_view(opened)


class AblationMathTests(unittest.TestCase):
    def test_typed_arm_gains_on_multi_file_gold(self) -> None:
        gold = ["src/backend/a.c", "src/backend/b.c"]
        current = ["src/backend/a.c", "src/backend/other.c"]
        typed = ["src/backend/a.c", "src/backend/b.c"]
        report = ablation.compare_arms(current, typed, gold, k=10)
        current_metrics = report["current"]
        typed_metrics = report["typed"]
        assert isinstance(current_metrics, dict)
        assert isinstance(typed_metrics, dict)
        self.assertFalse(current_metrics["all_gold_at_k"])
        self.assertTrue(typed_metrics["all_gold_at_k"])
        self.assertGreater(float(typed_metrics["mrr"]), 0.0)
        self.assertEqual(typed_metrics["extra_files"], 0)

    def test_union_keeps_typed_paths_ahead_of_briefing(self) -> None:
        ranked = retrieval.union_paths(
            ["src/backend/a.c"],
            ["src/backend/b.c", "src/backend/a.c", "src/backend/c.c"],
            2,
        )
        self.assertEqual(ranked, ["src/backend/a.c", "src/backend/b.c"])

    def test_mcnemar_and_percentile_are_stable(self) -> None:
        self.assertEqual(retrieval.mcnemar_p(0, 0), 1.0)
        self.assertLess(retrieval.mcnemar_p(8, 1), 0.05)
        self.assertEqual(retrieval.percentile([0.1, 0.2, 0.3, 0.4], 0.95), 0.4)
        with self.assertRaises(ValueError):
            retrieval.retrieval_report(sections=("holdout",))
