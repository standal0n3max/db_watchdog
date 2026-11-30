"""Офлайн-сравнение current-graph и typed-graph на dev+tune.

Считает локализацию файлов, токены сводки и время ``characterize_change``.
ITT, McNemar по pass@1, adherence и причины промаха агента здесь не появляются:
для них нужен отдельный прогон модели. Holdout не читается.

Adaptive strategy и память не включаются. План разрешает их только после
улучшения end-to-end, а этого прогона нет.
"""

from __future__ import annotations

import json
import math
import sqlite3
import time
import zlib
from pathlib import Path
from typing import cast

from beartype import beartype

from db_pipeline.benchmark import convert, paths
from db_pipeline.benchmark.graph import briefing as briefing_module
from db_pipeline.benchmark.graph import change as change_map
from db_pipeline.benchmark.graph import leakguard
from db_pipeline.benchmark.graph import split as split_module
from db_pipeline.benchmark.graph import view as graph_view
from db_pipeline.benchmark.graph.ablation import arm_metrics, compare_arms
from db_pipeline.benchmark.graph.gitgraph import graph_db
from db_pipeline.benchmark.graph.symbols import scan_symbols

K = 10
COST_RATIO_LIMIT = 1.25
PRECISION_LIMIT = 300

# End-to-end нет, поэтому эти части плана остаются выключенными.
ADAPTIVE_STRATEGY = "deferred"
MEMORY = "deferred"


@beartype
def percentile(values: list[float], fraction: float) -> float:
    """Порядковая оценка перцентиля. Пустой список даёт 0."""
    if len(values) == 0:
        return 0.0
    ordered = sorted(values)
    index = math.ceil(fraction * len(ordered)) - 1
    if index < 0:
        index = 0
    if index >= len(ordered):
        index = len(ordered) - 1
    return ordered[index]


@beartype
def mcnemar_p(typed_only: int, current_only: int) -> float:
    """Двусторонний p-value McNemar с поправкой непрерывности.

    ``typed_only`` — typed попал, current нет. ``current_only`` — наоборот.
    """
    total = typed_only + current_only
    if total == 0:
        return 1.0
    stat = (abs(typed_only - current_only) - 1) ** 2 / total
    if stat < 0:
        stat = 0.0
    return math.erfc(math.sqrt(stat / 2.0))


@beartype
def retrieval_report(
    data: Path | None = None, sections: tuple[str, ...] = ("dev", "tune")
) -> dict[str, object]:
    """Сравнивает руки на указанных секциях. По умолчанию только dev и tune."""
    if "holdout" in sections:
        raise ValueError("holdout в этот отчёт не входит")
    split = split_module.derive_split(data)
    names: list[str] = []
    for section in sections:
        names.extend(split[section])
    db = graph_db(data)
    rows: list[dict[str, object]] = []
    for name in names:
        rows.append(_one(db, name, data))
    summary = _summarize(rows)
    summary["sections"] = list(sections)
    summary["index_bytes"] = db.stat().st_size if db.is_file() else 0
    summary["e2e"] = {
        "itt_pass1": None,
        "mcnemar_pass1": None,
        "adherence": None,
        "not_localized": None,
        "wrong_file": None,
        "step_limits": None,
        "compaction": None,
        "agent_tokens": None,
        "agent_time": None,
        "reason": "нет прогона модели current-graph против typed-graph",
    }
    summary["adaptive_strategy"] = ADAPTIVE_STRATEGY
    summary["memory"] = MEMORY
    summary["exploratory_holdout"] = "не запускался; confirmatory holdout нужен новый"
    return summary


@beartype
def audit_precision(db: Path, limit: int = PRECISION_LIMIT) -> dict[str, object]:
    """Перепроверяет высоконадёжные рёбра по тексту blob.

    Это автоматическая сверка, не ручная разметка. Берутся первые ``limit``
    рёбер с confidence не ниже 0.9 в стабильном порядке.
    """
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        present = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'edges'"
        ).fetchone()
        if present is None:
            return {"sampled": 0, "precision": None, "reason": "нет таблицы edges"}
        rows = conn.execute(
            "SELECT blob_oid, path, rel, src_name, dst_name, line, confidence "
            "FROM edges WHERE confidence >= 0.9 "
            "ORDER BY blob_oid, path, rel, src_name, dst_name, line LIMIT ?",
            (limit,),
        ).fetchall()
        checked = 0
        held = 0
        misses: list[str] = []
        for row in rows:
            blob = str(row["blob_oid"])
            stored = conn.execute(
                "SELECT content_zlib FROM blobs WHERE blob_oid = ?", (blob,)
            ).fetchone()
            if stored is None:
                misses.append(f"{row['rel']} {row['dst_name']} нет blob")
                checked += 1
                continue
            text = zlib.decompress(stored[0]).decode("utf-8", "replace")
            checked += 1
            if _edge_holds(str(row["path"]), text, row):
                held += 1
            elif len(misses) < 12:
                misses.append(f"{row['rel']} {row['path']}:{row['line']} {row['dst_name']}")
    finally:
        conn.close()
    precision = None if checked == 0 else round(held / checked, 4)
    return {
        "sampled": checked,
        "held": held,
        "precision": precision,
        "threshold": 0.95,
        "ok": precision is not None and precision >= 0.95 and checked >= limit,
        "misses": misses,
    }


@beartype
def write_report(report: dict[str, object], data: Path | None = None) -> Path:
    """Пишет отчёт в ``data/reports``. Каталог данных в git не входит."""
    target = paths.reports_dir(data) / "graph-retrieval.json"
    target.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return target


@beartype
def _one(db: Path, name: str, data: Path | None) -> dict[str, object]:
    public = convert.load_public(name, data)
    oracle = convert.load_oracle(name, data)
    gold = convert.source_paths(str(oracle.get("reverse_patch") or ""))
    opened = graph_view.open_view(db, str(oracle["base"]), str(oracle["head"]))
    try:
        current = briefing_module.build_briefing(opened, public, include_change_map=False)
        started = time.perf_counter()
        typed_payload = change_map.characterize_change(
            opened, str(public.get("goal") or ""), _contract(public)
        )
        elapsed = time.perf_counter() - started
        typed_brief = briefing_module.build_briefing(opened, public, include_change_map=True)
    finally:
        graph_view.close_view(opened)
    current_paths = briefing_module.mentioned_paths(current.text)
    typed_paths = _path_list(typed_payload.get("candidate_paths"))
    mixed = union_paths(typed_paths, current_paths, K)
    compared = compare_arms(current_paths, typed_paths, gold, K)
    seeds = _seeds(public)
    matched = _matched_seeds(typed_payload)
    current_tokens = current.tokens
    typed_tokens = typed_brief.tokens
    ratio = 0.0 if current_tokens == 0 else typed_tokens / current_tokens
    twin = leakguard.prior_twin(leakguard.load_task(name, data), paths.pg_clone(data), data=data)
    return {
        "task": name,
        "area": str(public.get("area") or "").split(",", 1)[0].strip(),
        "gold_files": len(gold),
        "multi_file": len(gold) > 1,
        "catalog_crossing": any("/catalog/" in path or path.endswith(".dat") for path in gold),
        "degree": _degree(typed_payload),
        "prior_twin": bool(twin.get("prior_twin")),
        "current_paths": current_paths,
        "typed_paths": typed_paths,
        "union_paths": mixed,
        "union": arm_metrics(mixed, gold, K),
        "seeds": seeds,
        "matched_seeds": matched,
        "unmatched_seeds": [name for name in seeds if name not in matched],
        "gold_missed": [path for path in gold if path not in mixed],
        "current_tokens": current_tokens,
        "typed_tokens": typed_tokens,
        "token_ratio": round(ratio, 4),
        "query_seconds": round(elapsed, 4),
        "compared": compared,
    }


@beartype
def union_paths(typed: list[str], current: list[str], k: int) -> list[str]:
    """Сначала пути карты, затем сводка, пока не набрано ``k`` уникальных путей."""
    found: list[str] = []
    for path in [*typed, *current]:
        if path in found:
            continue
        found.append(path)
        if len(found) >= k:
            break
    return found


@beartype
def _seeds(public: dict[str, object]) -> list[str]:
    found = briefing_module.goal_identifiers(str(public.get("goal") or ""))
    for message in _contract(public):
        for name in briefing_module.goal_identifiers(message):
            if name not in found:
                found.append(name)
    return found


@beartype
def _matched_seeds(payload: dict[str, object]) -> list[str]:
    units = payload.get("candidate_units")
    if not isinstance(units, list):
        return []
    found: list[str] = []
    for item in cast("list[object]", units):
        if not isinstance(item, dict):
            continue
        row = cast("dict[str, object]", item)
        if str(row.get("reason") or "") != "seed":
            continue
        name = str(row.get("name") or "")
        if name != "" and name not in found:
            found.append(name)
    return found


@beartype
def _contract(public: dict[str, object]) -> list[str]:
    raw = public.get("contract")
    if not isinstance(raw, list):
        return []
    return [str(item) for item in cast("list[object]", raw)]


@beartype
def _path_list(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [str(item) for item in cast("list[object]", value)]


@beartype
def _degree(payload: dict[str, object]) -> int:
    evidence = payload.get("evidence")
    if not isinstance(evidence, list):
        return 0
    return len(cast("list[object]", evidence))


@beartype
def _summarize(rows: list[dict[str, object]]) -> dict[str, object]:
    current_hits: list[bool] = []
    typed_hits: list[bool] = []
    current_mrr: list[float] = []
    typed_mrr: list[float] = []
    current_extra: list[int] = []
    typed_extra: list[int] = []
    current_recall: list[float] = []
    typed_recall: list[float] = []
    ratios: list[float] = []
    times: list[float] = []
    typed_only = 0
    current_only = 0
    union_hits: list[bool] = []
    union_mrr: list[float] = []
    union_extra: list[int] = []
    union_recall: list[float] = []
    union_only = 0
    current_beats_union = 0
    multi_current: list[bool] = []
    multi_typed: list[bool] = []
    multi_union: list[bool] = []
    empty_seeds = 0
    unmatched_tasks = 0
    for row in rows:
        compared = row.get("compared")
        if not isinstance(compared, dict):
            continue
        mapping = cast("dict[str, object]", compared)
        current = _arm(mapping.get("current"))
        typed = _arm(mapping.get("typed"))
        current_hit = bool(current.get("all_gold_at_k"))
        typed_hit = bool(typed.get("all_gold_at_k"))
        current_hits.append(current_hit)
        typed_hits.append(typed_hit)
        if typed_hit and not current_hit:
            typed_only += 1
        if current_hit and not typed_hit:
            current_only += 1
        current_mrr.append(_as_float(current, "mrr"))
        typed_mrr.append(_as_float(typed, "mrr"))
        current_extra.append(_as_int(current, "extra_files"))
        typed_extra.append(_as_int(typed, "extra_files"))
        current_recall.append(_as_float(current, "unit_recall"))
        typed_recall.append(_as_float(typed, "unit_recall"))
        union = _arm(row.get("union"))
        union_hit = bool(union.get("all_gold_at_k"))
        union_hits.append(union_hit)
        union_mrr.append(_as_float(union, "mrr"))
        union_extra.append(_as_int(union, "extra_files"))
        union_recall.append(_as_float(union, "unit_recall"))
        if union_hit and not current_hit:
            union_only += 1
        if current_hit and not union_hit:
            current_beats_union += 1
        ratios.append(_as_float(row, "token_ratio"))
        times.append(_as_float(row, "query_seconds"))
        seeds = row.get("seeds")
        if isinstance(seeds, list) and len(cast("list[object]", seeds)) == 0:
            empty_seeds += 1
        unmatched = row.get("unmatched_seeds")
        if isinstance(unmatched, list) and len(cast("list[object]", unmatched)) > 0:
            unmatched_tasks += 1
        if bool(row["multi_file"]):
            multi_current.append(current_hit)
            multi_typed.append(typed_hit)
            multi_union.append(union_hit)
    current_rate = _rate(current_hits)
    typed_rate = _rate(typed_hits)
    multi_current_rate = _rate(multi_current)
    multi_typed_rate = _rate(multi_typed)
    mean_ratio = _mean(ratios)
    return {
        "tasks": len(rows),
        "all_gold_at_10": {
            "current": current_rate,
            "typed": typed_rate,
            "union": _rate(union_hits),
        },
        "multi_file_tasks": len(multi_current),
        "multi_file_all_gold_at_10": {
            "current": multi_current_rate,
            "typed": multi_typed_rate,
            "union": _rate(multi_union),
            "gain_pp": round((multi_typed_rate - multi_current_rate) * 100, 2),
            "union_gain_pp": round((_rate(multi_union) - multi_current_rate) * 100, 2),
        },
        "mrr": {
            "current": _mean(current_mrr),
            "typed": _mean(typed_mrr),
            "union": _mean(union_mrr),
        },
        "unit_recall": {
            "current": _mean(current_recall),
            "typed": _mean(typed_recall),
            "union": _mean(union_recall),
        },
        "extra_files_mean": {
            "current": _mean_int(current_extra),
            "typed": _mean_int(typed_extra),
            "union": _mean_int(union_extra),
        },
        "retrieval_mcnemar": {
            "typed_only": typed_only,
            "current_only": current_only,
            "p": round(mcnemar_p(typed_only, current_only), 4),
            "union_only": union_only,
            "current_only_vs_union": current_beats_union,
            "union_p": round(mcnemar_p(union_only, current_beats_union), 4),
        },
        "empty_seed_tasks": empty_seeds,
        "tasks_with_unmatched_seeds": unmatched_tasks,
        "token_ratio_mean": round(mean_ratio, 4),
        "token_ratio_ok": mean_ratio <= COST_RATIO_LIMIT,
        "p95_query_seconds": round(percentile(times, 0.95), 4),
        "strata": _strata(rows),
        "results": [_compact(row) for row in rows],
    }


@beartype
def _compact(row: dict[str, object]) -> dict[str, object]:
    return {
        "task": row["task"],
        "area": row["area"],
        "gold_files": row["gold_files"],
        "multi_file": row["multi_file"],
        "catalog_crossing": row["catalog_crossing"],
        "degree": row["degree"],
        "prior_twin": row["prior_twin"],
        "token_ratio": row["token_ratio"],
        "query_seconds": row["query_seconds"],
        "current_hit": _hit(row, "current"),
        "typed_hit": _hit(row, "typed"),
        "union_hit": bool(_arm(row.get("union")).get("all_gold_at_k")),
        "seeds": row.get("seeds"),
        "matched_seeds": row.get("matched_seeds"),
        "unmatched_seeds": row.get("unmatched_seeds"),
        "gold_missed": row.get("gold_missed"),
    }


@beartype
def _arm(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        return {
            "all_gold_at_k": False,
            "mrr": 0.0,
            "extra_files": 0,
            "unit_recall": 0.0,
        }
    return cast("dict[str, object]", value)


@beartype
def _strata(rows: list[dict[str, object]]) -> dict[str, object]:
    grouped: dict[str, list[dict[str, object]]] = {}
    for row in rows:
        keys = (
            f"area:{row['area']}",
            "gold:multi" if bool(row["multi_file"]) else "gold:one",
            "catalog:yes" if bool(row["catalog_crossing"]) else "catalog:no",
            "degree:high" if int(cast("int", row["degree"])) >= 8 else "degree:low",
            "prior_twin:yes" if bool(row["prior_twin"]) else "prior_twin:no",
        )
        for key in keys:
            grouped.setdefault(key, []).append(row)
    found: dict[str, object] = {}
    for key in sorted(grouped):
        bucket = grouped[key]
        typed_hits = [_hit(row, "typed") for row in bucket]
        current_hits = [_hit(row, "current") for row in bucket]
        found[key] = {
            "tasks": len(bucket),
            "current": _rate(current_hits),
            "typed": _rate(typed_hits),
        }
    return found


@beartype
def _hit(row: dict[str, object], arm: str) -> bool:
    compared = row.get("compared")
    if not isinstance(compared, dict):
        return False
    metrics = cast("dict[str, object]", compared).get(arm)
    if not isinstance(metrics, dict):
        return False
    return bool(cast("dict[str, object]", metrics).get("all_gold_at_k"))


@beartype
def _as_float(row: dict[str, object], key: str) -> float:
    value = row.get(key)
    if isinstance(value, bool) or not isinstance(value, int | float):
        return 0.0
    return float(value)


@beartype
def _as_int(row: dict[str, object], key: str) -> int:
    value = row.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        return 0
    return int(value)


@beartype
def _rate(flags: list[bool]) -> float:
    if len(flags) == 0:
        return 0.0
    return round(sum(1 for flag in flags if flag) / len(flags), 4)


@beartype
def _mean(values: list[float]) -> float:
    if len(values) == 0:
        return 0.0
    return round(sum(values) / len(values), 4)


@beartype
def _mean_int(values: list[int]) -> float:
    if len(values) == 0:
        return 0.0
    return round(sum(values) / len(values), 4)


@beartype
def _edge_holds(path: str, text: str, row: sqlite3.Row) -> bool:
    rel = str(row["rel"])
    destination = str(row["dst_name"])
    line = int(row["line"])
    lines = text.splitlines()
    snippet = lines[line - 1] if 1 <= line <= len(lines) else ""
    if rel == "INCLUDES":
        return "include" in snippet and destination in snippet
    if rel in ("DEFINES", "DECLARES"):
        symbols = scan_symbols(path, lines)
        if rel == "DEFINES":
            return any(item.name == destination and item.definition for item in symbols)
        return any(item.name == destination for item in symbols)
    if rel == "REGISTERS":
        return destination in text and ("proname" in text or "DATA(insert" in text)
    if rel == "CALLS":
        return f"{destination}(" in text
    return destination in text
