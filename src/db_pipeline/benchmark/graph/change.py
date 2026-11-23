"""Один запрос ``characterize_change`` и план поверх него.

Семя берётся только из переданных ``goal`` и ``contract``. Обход — один hop
с потолком степени. Co-change сюда не подмешивается.
"""

from __future__ import annotations

import sqlite3
from typing import cast

from beartype import beartype

from db_pipeline.benchmark.graph.facts import CALL_STOPLIST, EXTRACTOR_VERSION
from db_pipeline.benchmark.graph.view import GraphView, cutoff_meta, empty_payload, present_row

DEGREE_CAP = 8
UNIT_CAP = 12
EVIDENCE_CAP = 40

_INTEGRATION = frozenset(
    {
        "REGISTERS",
        "EXPOSES",
        "INCLUDES",
        "BUILT_IN",
        "USES_CATALOG",
        "DEPENDS_ON_BUILD_TARGET",
    }
)
_HEADER_RELS = frozenset({"INCLUDES"})
_REGISTER_RELS = frozenset({"REGISTERS", "EXPOSES", "USES_CATALOG"})
_BUILD_RELS = frozenset({"BUILT_IN", "DEPENDS_ON_BUILD_TARGET"})


@beartype
def characterize_change(
    view: GraphView, goal: str, contract: list[str] | None = None
) -> dict[str, object]:
    """Карта изменения: единицы, пути, поверхности, свидетельства и пробелы."""
    seeds = _seeds(goal, contract or [])
    if len(seeds) == 0:
        return empty_payload(view, "not_found")
    try:
        anchored = _anchored_units(view, seeds)
    except sqlite3.OperationalError:
        return empty_payload(view, "not_found")
    if len(anchored) == 0:
        return empty_payload(view, "not_found")
    evidence: list[dict[str, object]] = []
    unknowns: list[dict[str, object]] = []
    integration: list[dict[str, object]] = []
    verification: list[dict[str, object]] = []
    seen_units: set[tuple[str, str, str]] = set()
    candidate_units: list[dict[str, object]] = []
    for row in anchored[:UNIT_CAP]:
        fact = _unit_fact(view, row, "seed")
        evidence.append(fact)
        key = (str(row["kind"]), str(row["name"]), str(row["path"]))
        if key not in seen_units:
            seen_units.add(key)
            candidate_units.append(fact)
        _one_hop(
            view,
            row,
            evidence,
            unknowns,
            integration,
            verification,
            candidate_units,
            seen_units,
        )
        if len(evidence) >= EVIDENCE_CAP:
            break
    paths = _paths(candidate_units)
    payload: dict[str, object] = {
        "results": [present_row(item) for item in evidence],
        "candidate_units": [present_row(item) for item in candidate_units],
        "candidate_paths": paths,
        "integration_surfaces": [present_row(item) for item in integration],
        "evidence": [present_row(item) for item in evidence],
        "unknowns": [present_row(item) for item in unknowns],
        "verification_surfaces": [present_row(item) for item in verification],
        "plan": _plan(view, candidate_units, paths, integration, verification, unknowns),
        "extractor_version": EXTRACTOR_VERSION,
        "cutoff": cutoff_meta(view),
    }
    return payload


@beartype
def briefing_lines(payload: dict[str, object]) -> list[str]:
    """Короткие строки карты для сводки. Бюджет режет вызывающий."""
    rows = _dicts(payload.get("candidate_units"))
    if payload.get("error") or payload.get("results") == []:
        if len(rows) == 0:
            return ["- none"]
    lines: list[str] = []
    for item in rows[:4]:
        kind = str(item.get("kind", ""))
        name = str(item.get("name", ""))
        path = str(item.get("path", ""))
        line = str(item.get("line", ""))
        lines.append(f"- {kind} {name} {path}:{line}")
    for path in _strings(payload.get("candidate_paths"))[:4]:
        lines.append(f"- path {path}")
    if len(lines) == 0:
        return ["- none"]
    return lines


@beartype
def _dicts(value: object) -> list[dict[str, object]]:
    if not isinstance(value, list):
        return []
    found: list[dict[str, object]] = []
    for item in cast("list[object]", value):
        if isinstance(item, dict):
            found.append(cast("dict[str, object]", item))
    return found


@beartype
def _strings(value: object) -> list[str]:
    if not isinstance(value, list):
        return []
    return [str(item) for item in cast("list[object]", value)]


@beartype
def _seeds(goal: str, contract: list[str]) -> list[str]:
    from db_pipeline.benchmark.graph.briefing import goal_identifiers

    found = goal_identifiers(goal)
    for message in contract:
        for name in goal_identifiers(message):
            if name not in found:
                found.append(name)
    return found


@beartype
def _anchored_units(view: GraphView, seeds: list[str]) -> list[sqlite3.Row]:
    found: list[sqlite3.Row] = []
    seen: set[tuple[str, str, str, int]] = set()
    with view.lock:
        for name in seeds:
            rows = view.conn.execute(
                "SELECT u.blob_oid AS blob_oid, u.path AS path, u.name AS name, "
                "u.kind AS kind, u.line AS line, u.end_line AS end_line, "
                "u.confidence AS confidence, u.extractor AS extractor, u.detail AS detail "
                "FROM units u JOIN tree_entries t "
                "ON t.blob_oid = u.blob_oid AND t.path = u.path "
                "WHERE t.commit_oid = ? AND u.name = ? "
                "ORDER BY u.kind, u.path, u.line",
                (view.base_sha, name),
            ).fetchall()
            for row in rows:
                key = (str(row["kind"]), str(row["name"]), str(row["path"]), int(row["line"]))
                if key in seen:
                    continue
                seen.add(key)
                found.append(row)
    found.sort(key=lambda row: (0 if str(row["detail"]) == "definition" else 1, str(row["path"]), int(row["line"])))
    return found


@beartype
def _one_hop(
    view: GraphView,
    row: sqlite3.Row,
    evidence: list[dict[str, object]],
    unknowns: list[dict[str, object]],
    integration: list[dict[str, object]],
    verification: list[dict[str, object]],
    candidate_units: list[dict[str, object]],
    seen_units: set[tuple[str, str, str]],
) -> None:
    with view.lock:
        edges = view.conn.execute(
            "SELECT src_kind, src_name, rel, dst_kind, dst_name, dst_path, line, "
            "confidence, extractor, resolved, blob_oid, path "
            "FROM edges WHERE blob_oid = ? AND path = ? AND ("
            "(src_kind = ? AND src_name = ?) OR (dst_kind = ? AND dst_name = ?)"
            ") ORDER BY rel, dst_name, line",
            (
                str(row["blob_oid"]),
                str(row["path"]),
                str(row["kind"]),
                str(row["name"]),
                str(row["kind"]),
                str(row["name"]),
            ),
        ).fetchall()
    kept = 0
    for edge in edges:
        other = _other_name(edge, str(row["name"]))
        if other in CALL_STOPLIST:
            continue
        if kept >= DEGREE_CAP:
            break
        kept += 1
        fact = _edge_fact(view, edge)
        if len(evidence) < EVIDENCE_CAP:
            evidence.append(fact)
        rel = str(edge["rel"])
        if rel in _INTEGRATION:
            integration.append(fact)
        if rel == "TESTED_BY_STATIC" or str(edge["dst_kind"]) == "Test":
            verification.append(fact)
        if int(edge["resolved"]) == 0:
            unknowns.append(fact)
            continue
        other_kind = str(edge["dst_kind"]) if str(edge["src_name"]) == str(row["name"]) else str(edge["src_kind"])
        key = (other_kind, other, str(edge["path"]))
        if other != "" and key not in seen_units and len(candidate_units) < UNIT_CAP:
            seen_units.add(key)
            candidate_units.append(
                {
                    "name": other,
                    "kind": other_kind,
                    "path": str(edge["path"]),
                    "line": int(edge["line"]),
                    "end_line": int(edge["line"]),
                    "revision": view.base_sha,
                    "blob": str(edge["blob_oid"]),
                    "extractor": str(edge["extractor"]),
                    "reason": rel,
                    "confidence": float(edge["confidence"]),
                }
            )


@beartype
def _other_name(edge: sqlite3.Row, self_name: str) -> str:
    if str(edge["src_name"]) == self_name:
        return str(edge["dst_name"])
    return str(edge["src_name"])


@beartype
def _unit_fact(view: GraphView, row: sqlite3.Row, reason: str) -> dict[str, object]:
    return {
        "name": str(row["name"]),
        "kind": str(row["kind"]),
        "path": str(row["path"]),
        "line": int(row["line"]),
        "end_line": int(row["end_line"]),
        "revision": view.base_sha,
        "blob": str(row["blob_oid"]),
        "extractor": str(row["extractor"]),
        "confidence": float(row["confidence"]),
        "reason": reason,
    }


@beartype
def _edge_fact(view: GraphView, edge: sqlite3.Row) -> dict[str, object]:
    return {
        "name": str(edge["dst_name"]),
        "kind": str(edge["dst_kind"]),
        "rel": str(edge["rel"]),
        "src_kind": str(edge["src_kind"]),
        "src_name": str(edge["src_name"]),
        "path": str(edge["path"]),
        "dst_path": str(edge["dst_path"]),
        "line": int(edge["line"]),
        "end_line": int(edge["line"]),
        "revision": view.base_sha,
        "blob": str(edge["blob_oid"]),
        "extractor": str(edge["extractor"]),
        "confidence": float(edge["confidence"]),
        "resolved": int(edge["resolved"]),
        "reason": str(edge["rel"]),
    }


@beartype
def _paths(units: list[dict[str, object]]) -> list[str]:
    found: list[str] = []
    for item in units:
        path = str(item.get("path", ""))
        if path.startswith(("src/", "contrib/", "doc/")) and path not in found:
            found.append(path)
    return found


@beartype
def _plan(
    view: GraphView,
    units: list[dict[str, object]],
    paths: list[str],
    integration: list[dict[str, object]],
    verification: list[dict[str, object]],
    unknowns: list[dict[str, object]],
) -> dict[str, object]:
    """План только из путей, которые есть в дереве ``base_sha``."""
    files: list[dict[str, object]] = []
    unresolved: list[str] = []
    for path in paths:
        reason = _reason_for_path(units, path)
        if _path_exists(view, path):
            files.append(
                {
                    "path": path,
                    "reason": reason,
                    "revision": view.base_sha,
                    "extractor": EXTRACTOR_VERSION,
                }
            )
        else:
            unresolved.append(path)
    confidences: list[float] = []
    for item in units:
        value = item.get("confidence")
        if isinstance(value, int | float):
            confidences.append(float(value))
    mean = 0.0 if len(confidences) == 0 else sum(confidences) / len(confidences)
    return {
        "units": [
            {"name": str(item.get("name", "")), "kind": str(item.get("kind", "")), "reason": str(item.get("reason", ""))}
            for item in units
        ],
        "files": files,
        "registration_surfaces": _surface_paths(integration, _REGISTER_RELS),
        "header_surfaces": _surface_paths(integration, _HEADER_RELS),
        "build_surfaces": _surface_paths(integration, _BUILD_RELS),
        "checks": _checks(view, verification),
        "confidence": round(mean, 4),
        "unresolved": unresolved + [str(item.get("name", "")) for item in unknowns[:8]],
    }


@beartype
def _reason_for_path(units: list[dict[str, object]], path: str) -> str:
    for item in units:
        if str(item.get("path", "")) == path:
            return str(item.get("reason", "seed"))
    return "seed"


@beartype
def _path_exists(view: GraphView, path: str) -> bool:
    with view.lock:
        row = view.conn.execute(
            "SELECT 1 FROM tree_entries WHERE commit_oid = ? AND path = ?",
            (view.base_sha, path),
        ).fetchone()
    return row is not None


@beartype
def _surface_paths(items: list[dict[str, object]], rels: frozenset[str]) -> list[str]:
    found: list[str] = []
    for item in items:
        if str(item.get("rel", "")) not in rels:
            continue
        path = str(item.get("dst_path") or item.get("path") or "")
        if path != "" and path not in found:
            found.append(path)
    return found


@beartype
def _checks(view: GraphView, verification: list[dict[str, object]]) -> list[str]:
    found: list[str] = []
    for item in verification:
        path = str(item.get("path", ""))
        if path.startswith(("src/", "contrib/")) and _path_exists(view, path) and path not in found:
            found.append(path)
    return found
