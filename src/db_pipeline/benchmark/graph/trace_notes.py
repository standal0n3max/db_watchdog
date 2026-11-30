"""Разбор уже сохранённых прогонов dev+tune и их observations в Langfuse.

Новый прогон модели не запускается. Holdout не читается. Берутся последние
записи каждой руки по задачам dev и tune.
"""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import cast

from beartype import beartype

from db_pipeline.benchmark import paths
from db_pipeline.benchmark.causes import classify_records
from db_pipeline.benchmark.config import load_config
from db_pipeline.benchmark.eval import experiment_of, load_records
from db_pipeline.benchmark.graph import split as split_module
from db_pipeline.benchmark.graph.trace_dump import fetch_trace
from db_pipeline.benchmark.telemetry import health
from db_pipeline.environment import load_environment

GRAPH_MODES = ("graph", "graph_v2")


@beartype
def dev_tune_names(data: Path | None = None) -> list[str]:
    """Имена задач dev и tune в порядке split."""
    split = split_module.derive_split(data)
    names: list[str] = []
    for section in ("dev", "tune"):
        names.extend(split[section])
    return names


@beartype
def trace_report(data: Path | None = None) -> dict[str, object]:
    """Причины провалов, вызовы графа и сверка observations Langfuse."""
    load_environment()
    names = set(dev_tune_names(data))
    chosen = _latest(load_records(data), names)
    classified = classify_records(chosen, data)
    tools = _tool_counts(chosen)
    langfuse = _langfuse(chosen)
    return {
        "tasks": len(names),
        "runs": len(chosen),
        "experiments": _experiment_note(chosen),
        "causes": _cause_table(classified),
        "graph_tools": tools,
        "langfuse": langfuse,
    }


@beartype
def write_trace_report(report: dict[str, object], data: Path | None = None) -> Path:
    """Пишет разбор в ``data/reports/graph-trace-notes.json``."""
    target = paths.reports_dir(data) / "graph-trace-notes.json"
    target.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return target


@beartype
def _latest(records: list[dict[str, object]], names: set[str]) -> list[dict[str, object]]:
    best: dict[tuple[str, str], dict[str, object]] = {}
    for record in records:
        func = str(record.get("func") or "")
        mode = str(record.get("mode") or "")
        if func not in names or mode not in ("bare", *GRAPH_MODES):
            continue
        key = (func, mode)
        current = best.get(key)
        if current is None or str(record.get("started") or "") > str(current.get("started") or ""):
            best[key] = record
    return list(best.values())


@beartype
def _cause_table(rows: list[dict[str, object]]) -> dict[str, object]:
    table: dict[str, dict[str, int]] = {}
    passes: dict[str, int] = {}
    totals: dict[str, int] = {}
    for row in rows:
        mode = str(row.get("mode") or "")
        cause = str(row.get("cause") or "")
        totals[mode] = totals.get(mode, 0) + 1
        if bool(row.get("pass")):
            passes[mode] = passes.get(mode, 0) + 1
        bucket = table.setdefault(mode, {})
        bucket[cause] = bucket.get(cause, 0) + 1
    return {"by_mode": table, "passes": passes, "runs": totals}


@beartype
def _tool_counts(records: list[dict[str, object]]) -> dict[str, object]:
    names: Counter[str] = Counter()
    called = 0
    graph_runs = 0
    compaction = 0
    step_limit = 0
    for record in records:
        if str(record.get("mode") or "") not in GRAPH_MODES:
            continue
        graph_runs += 1
        events = record.get("tool_events")
        used = False
        if isinstance(events, list):
            for item in cast("list[object]", events):
                if not isinstance(item, dict):
                    continue
                tool = str(cast("dict[str, object]", item).get("tool") or "")
                if "graph_" in tool or tool.startswith("graph"):
                    names[tool] += 1
                    used = True
        if used or int(_int(record.get("agent_mcp_calls"))) > 0:
            called += 1
        if _compacted(record):
            compaction += 1
        if _hit_step_limit(record):
            step_limit += 1
    return {
        "graph_runs": graph_runs,
        "runs_that_called_graph": called,
        "runs_without_graph_call": graph_runs - called,
        "compaction_runs": compaction,
        "step_limit_runs": step_limit,
        "tool_calls": dict(names.most_common()),
    }


@beartype
def _langfuse(records: list[dict[str, object]]) -> dict[str, object]:
    config = load_config()
    alive, detail = health(config.otel)
    graph_records = [record for record in records if str(record.get("mode") or "") in GRAPH_MODES]
    if not alive:
        return {
            "ok": False,
            "detail": detail,
            "traces_requested": 0,
            "local_tool_events": _event_totals(graph_records),
        }
    fetched = 0
    matched = 0
    mismatches: list[str] = []
    observation_names: Counter[str] = Counter()
    observation_types: Counter[str] = Counter()
    errors = 0
    for record in graph_records:
        trace_id = str(record.get("trace_id") or "")
        if trace_id == "":
            continue
        payload = fetch_trace(config, trace_id)
        trace = payload.get("trace")
        if not isinstance(trace, dict) or cast("dict[str, object]", trace).get("ok") is False:
            errors += 1
            continue
        fetched += 1
        observations = payload.get("observations")
        remote: list[object] = (
            cast("list[object]", observations) if isinstance(observations, list) else []
        )
        for item in remote:
            if not isinstance(item, dict):
                continue
            row = cast("dict[str, object]", item)
            observation_types[str(row.get("type") or "")] += 1
            observation_names[str(row.get("name") or "")] += 1
        local = _event_totals([record])["events"]
        if int(local) == len(remote):
            matched += 1
        elif len(mismatches) < 8:
            mismatches.append(
                f"{record.get('func')} local={local} observations={len(remote)}"
            )
    return {
        "ok": True,
        "detail": detail,
        "traces_requested": len(graph_records),
        "traces_fetched": fetched,
        "errors": errors,
        "event_count_matches": matched,
        "mismatches": mismatches,
        "observation_types": dict(observation_types),
        "observation_names": dict(observation_names.most_common(20)),
    }


@beartype
def _event_totals(records: list[dict[str, object]]) -> dict[str, int]:
    events = 0
    for record in records:
        raw = record.get("tool_events")
        if isinstance(raw, list):
            events += len(cast("list[object]", raw))
    return {"runs": len(records), "events": events}


@beartype
def _compacted(record: dict[str, object]) -> bool:
    generations = record.get("generations")
    if not isinstance(generations, list):
        return False
    for item in cast("list[object]", generations):
        if isinstance(item, dict) and cast("dict[str, object]", item).get("compaction") is True:
            return True
    completion = record.get("completion")
    return isinstance(completion, dict) and cast("dict[str, object]", completion).get("compacted") is True


@beartype
def _hit_step_limit(record: dict[str, object]) -> bool:
    completion = record.get("completion")
    if isinstance(completion, dict) and cast("dict[str, object]", completion).get("outcome") == "step_limit":
        return True
    return str(record.get("verdict") or "") == "step_limit"


@beartype
def _int(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        return 0
    return value


@beartype
def _experiment_note(records: list[dict[str, object]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for record in records:
        key = experiment_of(record) or "без experiment_id"
        counts[key] = counts.get(key, 0) + 1
    return counts
