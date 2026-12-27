"""Сверка фильтра PostgreSQL: размеченная двадцатка.

``write_postgres_labeled_report(fixture, data)`` читает ``tests/fixtures/labeled_postgres.json`` и зовёт ``filter_candidate`` со списками ``solution`` и ``test_files`` образца. Журнал — ``data/postgres_labeled.jsonl``, заметки — ``data/postgres_filter_notes.md``. Метки фикстуры не правятся. Возвращает пару (сколько совпало, сколько строк).
"""

from __future__ import annotations

import json
from pathlib import Path

from beartype import beartype

from db_pipeline.config import CoreConfig, load_cores, require_core
from db_pipeline.filter_rules import filter_candidate
from db_pipeline.models import ChangeView, FileChange
from db_pipeline.parsing import as_dict, as_int, as_object_list, as_str, as_str_list, load_json_file
from db_pipeline.paths import project_root, resolve_data


@beartype
def write_postgres_labeled_report(fixture: Path | None = None, data: Path | None = None) -> tuple[int, int]:
    source = project_root() / "tests" / "fixtures" / "labeled_postgres.json" if fixture is None else fixture
    root = resolve_data(data)
    payload = as_dict(load_json_file(source), "fixture")
    rows = as_object_list(payload.get("changes"), "fixture.changes")
    core = require_core(load_cores(), "postgres")
    matched, lines, mismatches = _score_rows(rows, core)
    report = root / "postgres_labeled.jsonl"
    report.write_text("\n".join(lines) + "\n", encoding="utf-8")
    _write_notes(root, matched, len(rows), mismatches)
    return matched, len(rows)


@beartype
def _score_rows(
    rows: list[object],
    core: CoreConfig,
) -> tuple[int, list[str], list[str]]:
    matched = 0
    lines: list[str] = []
    mismatches: list[str] = []
    for row in rows:
        item = as_dict(row, "change")
        change, solution_paths, test_paths = _change_from_row(item)
        expected = as_str(item.get("expected"), "expected")
        decision = filter_candidate(change, core, set(), solution_paths, test_paths)
        actual = "accept" if decision.accept else "reject"
        ok = actual == expected
        if ok:
            matched += 1
        else:
            mismatches.append(f"{change.sha[:12]}: разметка {expected}, фильтр {actual} ({decision.reason_code})")
        record = {
            "sha": change.sha,
            "subject": change.subject,
            "expected": expected,
            "decision": actual,
            "reason_code": decision.reason_code,
            "reason": decision.reason,
            "match": ok,
        }
        lines.append(json.dumps(record, ensure_ascii=False))
    return matched, lines, mismatches


@beartype
def _change_from_row(item: dict[str, object]) -> tuple[ChangeView, list[str], list[str]]:
    files: list[FileChange] = []
    for raw in as_object_list(item.get("files"), "files"):
        row = as_dict(raw, "file")
        files.append(
            FileChange(
                path=as_str(row.get("path"), "path"),
                additions=as_int(row.get("additions"), "additions"),
                deletions=as_int(row.get("deletions"), "deletions"),
                status=as_str(row.get("status", "modified"), "status"),
            )
        )
    change = ChangeView(
        sha=as_str(item.get("sha"), "sha"),
        repository_id="postgres",
        subject=as_str(item.get("subject"), "subject"),
        body=as_str(item.get("body"), "body"),
        parent_count=as_int(item.get("parent_count"), "parent_count"),
        files=files,
        pr_number=None,
        base_sha=as_str(item.get("base_sha"), "base_sha"),
    )
    return (
        change,
        as_str_list(item.get("solution_paths"), "solution_paths"),
        as_str_list(item.get("test_paths"), "test_paths"),
    )


@beartype
def _write_notes(
    root: Path,
    labeled_matched: int,
    labeled_total: int,
    mismatches: list[str],
) -> None:
    lines = ["# Фильтр PostgreSQL", ""]
    if labeled_total > 0:
        lines.append(f"Заранее отмеченная двадцатка: {labeled_matched} из {labeled_total}.")
    lines.append("")
    if len(mismatches) == 0:
        lines.append("Расхождений нет.")
    else:
        lines.append("Расхождения:")
        lines.extend(f"- {item}" for item in mismatches)
    (root / "postgres_filter_notes.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
