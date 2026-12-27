"""Один запрос ``characterize_change`` и план поверх него.

Семя берётся только из переданных ``goal`` и ``contract``. Обход — один hop
с потолком степени. Co-change сюда не подмешивается.
"""

from __future__ import annotations

import re
import sqlite3
from typing import cast

from beartype import beartype

from db_pipeline.benchmark.graph.facts import CALL_STOPLIST, EXTRACTOR_VERSION
from db_pipeline.benchmark.graph.view import GraphView, cutoff_meta, empty_payload, present_row

DEGREE_CAP = 8
UNIT_CAP = 12
EVIDENCE_CAP = 40
WORD_SEED_CAP = 4
SUBSTRING_CAP = 2
REVERSE_PATH_CAP = 6
REVERSE_DEGREE_LIMIT = 12
INCLUDE_PATH_CAP = 4

_PG_NAME_RE = re.compile(r"pg_[a-z][a-z0-9_]*\Z")
_WORD_RE = re.compile(r"[A-Za-z][A-Za-z0-9]{3,}")
_CAMEL_SPLIT_RE = re.compile(r"([a-z0-9])([A-Z])")
_CATALOG_VERSION_RE = re.compile(r"catversion|catalog version", re.IGNORECASE)
_MAKER_PREFIXES = ("make", "transform", "ExecEval", "Exec")
_CATALOG_ONLY = frozenset(
    {
        "src/include/catalog/pg_proc.dat",
        "src/include/catalog/pg_type.dat",
    }
)
_PREFERRED_KINDS = frozenset(
    {
        "Function",
        "Typedef",
        "Struct",
        "Macro",
        "SqlFunction",
        "CatalogEntry",
        "Operator",
    }
)
# Общие слова постановки. Точное совпадение с узлом от них не берётся.
_WORD_STOP = frozenset(
    {
        "fix", "fixed", "fixes", "type", "types", "column", "columns", "table",
        "tables", "index", "indexes", "error", "errors", "this", "that", "with",
        "from", "into", "when", "where", "which", "while", "have", "been", "were",
        "will", "would", "could", "should", "there", "their", "them", "they",
        "then", "than", "also", "only", "such", "some", "other", "over", "under",
        "after", "before", "about", "using", "used", "make", "made", "does",
        "function", "functions", "commit", "patch", "change", "changes", "result",
        "results", "return", "returns", "value", "values", "name", "names", "file",
        "files", "code", "test", "tests", "true", "false", "null", "case", "else",
        "select", "insert", "update", "delete", "create", "alter", "drop", "grant",
        "public", "user", "users", "role", "roles", "owner", "check", "checks",
        "data", "input", "output", "string", "integer", "number", "support",
        "supported", "existing", "allow", "allowed", "added", "new", "old", "not",
        "for", "and", "the", "are", "was", "can", "but", "its", "per", "via",
        "json", "merge", "explain", "returning", "default", "empty", "none",
        "unique", "absent", "unknown", "group", "order", "limit", "usage",
        "privilege", "privileges", "security", "omission", "changing", "prevent",
        "depend", "depends", "later", "without", "these", "those", "each", "both",
        "note", "based", "list", "must", "more", "most", "same", "just", "like",
        "sure", "need", "needed", "work", "works", "even", "still", "already",
        "because", "during", "within", "across", "between", "against", "instead",
        "another", "others", "postgres", "postgresql", "backpatch", "where",
        "commit", "since", "however", "while", "this", "that", "when", "also",
        "only", "into", "from", "with", "have", "been", "will", "they", "them",
    }
)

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
    text = _task_text(goal, contract or [])
    identifiers = _seeds(goal, contract or [])
    command_names = _command_names(view, text)
    for name in reversed(command_names):
        if name not in identifiers:
            identifiers.insert(0, name)
    named_paths = _named_paths(view, text)
    try:
        anchored_ids = _anchored_units(view, identifiers) if len(identifiers) > 0 else []
        word_names, ambiguous_names = _word_seeds(
            view, text, identifiers, allow_substring=len(anchored_ids) == 0
        )
    except sqlite3.OperationalError:
        return empty_payload(view, "not_found")
    seeds = list(identifiers)
    for name in word_names:
        if name not in seeds:
            seeds.append(name)
    try:
        anchored = _anchored_units(view, seeds) if len(seeds) > 0 else []
    except sqlite3.OperationalError:
        return empty_payload(view, "not_found")
    anchored = _rank_anchored(anchored, named_paths, command_names, identifiers)
    surface_paths = _catalog_and_typedef_paths(view, seeds, anchored, text)
    if (
        len(anchored) == 0
        and len(surface_paths) == 0
        and len(named_paths) == 0
        and len(ambiguous_names) == 0
    ):
        return empty_payload(view, "not_found")
    evidence: list[dict[str, object]] = []
    unknowns: list[dict[str, object]] = []
    integration: list[dict[str, object]] = []
    verification: list[dict[str, object]] = []
    seen_units: set[tuple[str, str, str]] = set()
    candidate_units: list[dict[str, object]] = []
    reverse_added = 0
    include_added = 0
    hopped: set[str] = set()
    include_paths: set[str] = set()
    neighbored: set[str] = set()
    for path in named_paths:
        include_added = _append_named_file(
            view,
            path,
            text,
            seeds,
            evidence,
            unknowns,
            integration,
            candidate_units,
            seen_units,
            include_added,
            include_paths,
        )
    for row in anchored[:UNIT_CAP]:
        fact = _unit_fact(view, row, "seed")
        evidence.append(fact)
        key = (str(row["kind"]), str(row["name"]), str(row["path"]))
        if key not in seen_units:
            seen_units.add(key)
            candidate_units.append(fact)
        seed_name = str(row["name"])
        exact_command = seed_name in command_names and str(row["detail"]) == "definition"
        if exact_command and seed_name not in neighbored:
            neighbored.add(seed_name)
            _append_neighbors(view, row, evidence, candidate_units, seen_units)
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
        if seed_name not in hopped:
            hopped.add(seed_name)
            reverse_added = _reverse_hop(
                view,
                seed_name,
                _paths_of(anchored, seed_name),
                evidence,
                candidate_units,
                seen_units,
                reverse_added,
            )
        if str(row["path"]) not in include_paths:
            include_paths.add(str(row["path"]))
            include_added = _resolve_includes(
                view,
                str(row["blob_oid"]),
                str(row["path"]),
                text,
                seeds,
                unknowns,
                integration,
                candidate_units,
                seen_units,
                include_added,
            )
        if len(evidence) >= EVIDENCE_CAP:
            break
    _attach_ambiguous(view, ambiguous_names, evidence, candidate_units, seen_units)
    _attach_surface_paths(view, surface_paths, evidence, candidate_units, seen_units)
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
        reason = str(item.get("reason", ""))
        suffix = f" {reason}" if reason in {"neighbor", "ambiguous"} else ""
        lines.append(f"- {kind} {name} {path}:{line}{suffix}")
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
def _task_text(goal: str, contract: list[str]) -> str:
    return "\n".join([goal, *contract])


@beartype
def _word_seeds(
    view: GraphView, text: str, identifiers: list[str], allow_substring: bool
) -> tuple[list[str], list[str]]:
    """Точные имена узлов из слов постановки и, если их нет, подстрока.

    Одно подстрочное имя остаётся семенем, как ``base64`` → ``pg_base64_encode``.
    Несколько похожих имён не выбирают победителя: до трёх кандидатов с
    пометкой неоднозначности.
    """
    exact: list[str] = []
    pending: list[str] = []
    seen: set[str] = set(identifiers)
    for word in _content_words(text):
        if word in seen:
            continue
        seen.add(word)
        if _has_exact_unit(view, word):
            if _exact_is_usable(view, word):
                exact.append(word)
            continue
        if allow_substring and _substring_worthy(word):
            pending.append(word)
        if len(exact) >= WORD_SEED_CAP:
            break
    found = exact[:WORD_SEED_CAP]
    ambiguous: list[str] = []
    if not allow_substring:
        return found, ambiguous
    pending.sort(key=lambda word: (0 if any(char.isdigit() for char in word) else 1, -len(word), word))
    for word in pending:
        if len(found) >= WORD_SEED_CAP and len(ambiguous) >= 3:
            break
        names = _substring_names(view, word)
        if len(names) == 1:
            if len(found) >= WORD_SEED_CAP:
                continue
            if sum(1 for item in found if item not in exact) >= SUBSTRING_CAP:
                continue
            name = names[0]
            if name in found or name in identifiers:
                continue
            found.append(name)
            continue
        for name in names:
            if name in found or name in identifiers or name in ambiguous:
                continue
            if len(ambiguous) >= 3:
                break
            ambiguous.append(name)
    return found, ambiguous


@beartype
def _content_words(text: str) -> list[str]:
    found: list[str] = []
    for word in _WORD_RE.findall(text):
        if word.lower() in _WORD_STOP:
            continue
        if len(word) >= 2 and word[0].isupper() and word[1:].islower():
            continue
        if word.islower() and not any(char.isdigit() for char in word) and not word.isupper():
            # Строчные без цифры идут только в подстроку, если слово длинное.
            if len(word) < 6:
                continue
        if word not in found:
            found.append(word)
    return found


@beartype
def _substring_worthy(word: str) -> bool:
    if any(char.isdigit() for char in word):
        return True
    return word.islower() and len(word) >= 6


@beartype
def _has_exact_unit(view: GraphView, name: str) -> bool:
    with view.lock:
        row = view.conn.execute(
            "SELECT 1 FROM units u JOIN tree_entries t "
            "ON t.blob_oid = u.blob_oid AND t.path = u.path "
            "WHERE t.commit_oid = ? AND u.name = ? LIMIT 1",
            (view.base_sha, name),
        ).fetchone()
    return row is not None


@beartype
def _exact_is_usable(view: GraphView, name: str) -> bool:
    with view.lock:
        rows = view.conn.execute(
            "SELECT DISTINCT u.path AS path FROM units u JOIN tree_entries t "
            "ON t.blob_oid = u.blob_oid AND t.path = u.path "
            "WHERE t.commit_oid = ? AND u.name = ?",
            (view.base_sha, name),
        ).fetchall()
    paths = {str(row["path"]) for row in rows}
    if len(paths) == 0 or len(paths) > 3:
        return False
    return not paths <= _CATALOG_ONLY


@beartype
def _substring_names(view: GraphView, word: str) -> list[str]:
    """Одно лучшее имя или до трёх похожих, если победителя нет.

    Похожие делят один ранг без учёта длины: более короткое имя тогда
    не объявляется единственным семенем.
    """
    needle = word.lower()
    with view.lock:
        rows = view.conn.execute(
            "SELECT u.name AS name, u.kind AS kind, u.path AS path, u.detail AS detail "
            "FROM units u JOIN tree_entries t "
            "ON t.blob_oid = u.blob_oid AND t.path = u.path "
            "WHERE t.commit_oid = ? AND instr(lower(u.name), ?) > 0 "
            "ORDER BY length(u.name), u.name LIMIT 80",
            (view.base_sha, needle),
        ).fetchall()
    best_prefix: tuple[int, int, int, int] | None = None
    best_name = ""
    best_rank: tuple[int, int, int, int, int, str] | None = None
    grouped: list[tuple[tuple[int, int, int, int], str]] = []
    for row in rows:
        name = str(row["name"])
        if name.lower() == needle:
            continue
        rank = _substring_rank(name, str(row["kind"]), str(row["path"]), str(row["detail"]), needle)
        prefix = (rank[0], rank[1], rank[2], rank[3])
        grouped.append((prefix, name))
        if best_rank is None or rank < best_rank:
            best_rank = rank
            best_prefix = prefix
            best_name = name
    if best_prefix is None or best_name == "":
        return []
    similar: list[str] = []
    for prefix, name in grouped:
        if prefix != best_prefix or name in similar:
            continue
        similar.append(name)
    if len(similar) <= 1:
        return [best_name]
    similar.sort()
    return similar[:3]


@beartype
def _substring_rank(name: str, kind: str, path: str, detail: str, needle: str) -> tuple[int, int, int, int, int, str]:
    token = 0 if _has_token(name, needle) else 1
    kind_rank = 0 if kind in _PREFERRED_KINDS else 1
    definition = 0 if detail == "definition" else 1
    place = 0 if path.startswith("src/backend/") else 1
    return (token, kind_rank, definition, place, len(name), name)


@beartype
def _has_token(name: str, needle: str) -> bool:
    split = _CAMEL_SPLIT_RE.sub(r"\1 \2", name)
    parts = re.split(r"[^A-Za-z0-9]+", split.lower())
    return needle in parts


@beartype
def _catalog_and_typedef_paths(
    view: GraphView,
    seeds: list[str],
    anchored: list[sqlite3.Row],
    text: str,
) -> list[tuple[str, str]]:
    """Каталог для ``pg_*`` и ``typedefs.list`` для SQL-типа."""
    kinds: dict[str, set[str]] = {}
    details: dict[str, set[str]] = {}
    for row in anchored:
        name = str(row["name"])
        kinds.setdefault(name, set()).add(str(row["kind"]))
        details.setdefault(name, set()).add(str(row["detail"]))
    found: list[tuple[str, str]] = []
    seen: set[str] = set()
    bump = _CATALOG_VERSION_RE.search(text) is not None
    for name in seeds:
        seed_kinds = kinds.get(name, set())
        if _is_catalog_seed(name, seed_kinds):
            for path in (
                f"src/include/catalog/{name}.h",
                f"src/include/catalog/{name}.dat",
                "src/backend/catalog/system_views.sql",
            ):
                _add_existing(view, found, seen, path, "catalog")
            if bump:
                _add_existing(view, found, seen, "src/include/catalog/catversion.h", "catalog")
        if _is_sql_type(name, seed_kinds, details.get(name, set())):
            _add_existing(view, found, seen, "src/tools/pgindent/typedefs.list", "typedef")
    return found


@beartype
def _is_catalog_seed(name: str, kinds: set[str]) -> bool:
    if _PG_NAME_RE.fullmatch(name) is None:
        return False
    if len(kinds) == 0:
        return True
    return "CatalogEntry" in kinds or "Typedef" in kinds


@beartype
def _is_sql_type(name: str, kinds: set[str], details: set[str]) -> bool:
    if "Typedef" not in kinds:
        return False
    return "typname" in details or name.startswith("pg_")


@beartype
def _add_existing(
    view: GraphView,
    found: list[tuple[str, str]],
    seen: set[str],
    path: str,
    reason: str,
) -> None:
    if path in seen or not _path_exists(view, path):
        return
    seen.add(path)
    found.append((path, reason))


@beartype
def _attach_surface_paths(
    view: GraphView,
    surfaces: list[tuple[str, str]],
    evidence: list[dict[str, object]],
    candidate_units: list[dict[str, object]],
    seen_units: set[tuple[str, str, str]],
) -> None:
    for path, reason in surfaces:
        blob = _blob_of(view, path)
        fact: dict[str, object] = {
            "name": path.rsplit("/", 1)[-1],
            "kind": "File",
            "path": path,
            "line": 1,
            "end_line": 1,
            "revision": view.base_sha,
            "blob": blob,
            "extractor": EXTRACTOR_VERSION,
            "confidence": 0.8,
            "reason": reason,
        }
        key = ("File", path, path)
        if key in seen_units:
            continue
        seen_units.add(key)
        candidate_units.append(fact)
        if len(evidence) < EVIDENCE_CAP:
            evidence.append(fact)


@beartype
def _blob_of(view: GraphView, path: str) -> str:
    with view.lock:
        row = view.conn.execute(
            "SELECT blob_oid FROM tree_entries WHERE commit_oid = ? AND path = ?",
            (view.base_sha, path),
        ).fetchone()
    if row is None:
        return ""
    return str(row[0])


@beartype
def _paths_of(rows: list[sqlite3.Row], name: str) -> set[str]:
    return {str(row["path"]) for row in rows if str(row["name"]) == name}


@beartype
def _reverse_hop(
    view: GraphView,
    seed: str,
    origin_paths: set[str],
    evidence: list[dict[str, object]],
    candidate_units: list[dict[str, object]],
    seen_units: set[tuple[str, str, str]],
    already: int,
) -> int:
    """Рёбра базы, где ``dst_name`` — семя или ``make``/``transform``/``Exec`` + семя.

    Потолок степени общий. Имена с сотнями вызовов не разворачиваются:
    иначе они вытесняют gold из первой десятки.
    """
    if seed in CALL_STOPLIST or already >= REVERSE_PATH_CAP:
        return already
    names = _maker_names(seed)
    if _destination_count(view, seed) <= REVERSE_DEGREE_LIMIT:
        names = [seed, *names]
    if len(names) == 0:
        return already
    placeholders = ", ".join("?" for _ in names)
    with view.lock:
        rows = view.conn.execute(
            "SELECT e.path AS path, e.rel AS rel, e.src_kind AS src_kind, "
            "e.src_name AS src_name, e.dst_kind AS dst_kind, e.dst_name AS dst_name, "
            "e.line AS line, e.blob_oid AS blob_oid, e.extractor AS extractor, "
            "e.confidence AS confidence, e.resolved AS resolved, e.dst_path AS dst_path "
            "FROM edges e JOIN tree_entries t "
            "ON t.blob_oid = e.blob_oid AND t.path = e.path "
            "WHERE t.commit_oid = ? AND e.dst_name IN (" + placeholders + ") "
            "ORDER BY e.path, e.line",
            (view.base_sha, *names),
        ).fetchall()
    ranked = sorted(rows, key=lambda row: (0 if str(row["dst_name"]) != seed else 1, str(row["path"]), int(row["line"])))
    added = already
    seen_paths: set[str] = set()
    for edge in ranked:
        path = str(edge["path"])
        if path in origin_paths or path in seen_paths:
            continue
        if added >= REVERSE_PATH_CAP:
            break
        seen_paths.add(path)
        added += 1
        other = str(edge["src_name"])
        if other in CALL_STOPLIST:
            continue
        fact = _edge_fact(view, edge)
        if len(evidence) < EVIDENCE_CAP:
            evidence.append(fact)
        key = (str(edge["src_kind"]), other, path)
        if other != "" and key not in seen_units and len(candidate_units) < UNIT_CAP + REVERSE_PATH_CAP:
            seen_units.add(key)
            candidate_units.append(
                {
                    "name": other,
                    "kind": str(edge["src_kind"]),
                    "path": path,
                    "line": int(edge["line"]),
                    "end_line": int(edge["line"]),
                    "revision": view.base_sha,
                    "blob": str(edge["blob_oid"]),
                    "extractor": str(edge["extractor"]),
                    "reason": str(edge["rel"]),
                    "confidence": float(edge["confidence"]),
                }
            )
    return added


@beartype
def _maker_names(seed: str) -> list[str]:
    if seed == "" or seed.isupper() or not any(char.isupper() for char in seed):
        return []
    return [prefix + seed for prefix in _MAKER_PREFIXES]


@beartype
def _destination_count(view: GraphView, name: str) -> int:
    with view.lock:
        row = view.conn.execute(
            "SELECT count(*) AS n FROM edges e JOIN tree_entries t "
            "ON t.blob_oid = e.blob_oid AND t.path = e.path "
            "WHERE t.commit_oid = ? AND e.dst_name = ?",
            (view.base_sha, name),
        ).fetchone()
    if row is None:
        return 0
    return int(row["n"])


@beartype
def _resolve_includes(
    view: GraphView,
    blob: str,
    path: str,
    text: str,
    seeds: list[str],
    unknowns: list[dict[str, object]],
    integration: list[dict[str, object]],
    candidate_units: list[dict[str, object]],
    seen_units: set[tuple[str, str, str]],
    already: int,
) -> int:
    """Единственный путь базы, равный заголовку или заканчивающийся на ``/header``.

    Иначе заголовок остаётся в ``unknowns``. В кандидаты попадает только
    заголовок, который прямо назван в постановке: иначе каждый ``#include``
    занимает место gold-файла.
    """
    with view.lock:
        edges = view.conn.execute(
            "SELECT src_kind, src_name, rel, dst_kind, dst_name, dst_path, line, "
            "confidence, extractor, resolved, blob_oid, path "
            "FROM edges WHERE blob_oid = ? AND path = ? AND rel = 'INCLUDES' "
            "ORDER BY line",
            (blob, path),
        ).fetchall()
    added = already
    for edge in edges:
        header = str(edge["dst_name"])
        matches = _header_paths(view, header)
        fact = _edge_fact(view, edge)
        if len(matches) != 1:
            unknowns.append(fact)
            continue
        resolved = dict(fact)
        resolved["path"] = matches[0]
        resolved["dst_path"] = matches[0]
        resolved["resolved"] = 1
        integration.append(resolved)
        if added >= INCLUDE_PATH_CAP or not _header_wanted(header, text, seeds):
            continue
        key = ("File", matches[0], matches[0])
        if key in seen_units:
            continue
        seen_units.add(key)
        added += 1
        candidate_units.append(
            {
                "name": header,
                "kind": "File",
                "path": matches[0],
                "line": int(edge["line"]),
                "end_line": int(edge["line"]),
                "revision": view.base_sha,
                "blob": _blob_of(view, matches[0]),
                "extractor": str(edge["extractor"]),
                "reason": "INCLUDES",
                "confidence": float(edge["confidence"]),
            }
        )
    return added


@beartype
def _header_paths(view: GraphView, header: str) -> list[str]:
    if header == "" or "/" in header and header.startswith("/"):
        return []
    suffix = "/" + header
    escaped = suffix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    with view.lock:
        rows = view.conn.execute(
            "SELECT path FROM tree_entries WHERE commit_oid = ? AND "
            "(path = ? OR path LIKE ? ESCAPE '\\')",
            (view.base_sha, header, "%" + escaped),
        ).fetchall()
    found: list[str] = []
    for row in rows:
        path = str(row["path"])
        if path == header or path.endswith(suffix):
            if path not in found:
                found.append(path)
    return found


@beartype
def _header_wanted(header: str, text: str, seeds: list[str]) -> bool:
    base = header.rsplit("/", 1)[-1]
    if base != "" and base in text:
        return True
    if header in text:
        return True
    stem = base.rsplit(".", 1)[0]
    if stem == "":
        return False
    return any(stem in seed for seed in seeds)


@beartype
def _command_names(view: GraphView, text: str) -> list[str]:
    """CamelCase команды, у которой в дереве базы есть точный узел."""
    from db_pipeline.benchmark.graph.briefing import sql_command_names

    found: list[str] = []
    for name in sql_command_names(text):
        if name in found:
            continue
        if _has_exact_unit(view, name) and _exact_is_usable(view, name):
            found.append(name)
    return found


@beartype
def _named_paths(view: GraphView, text: str) -> list[str]:
    """Файл, названный в постановке и однозначно лежащий в дереве базы.

    Несколько путей с одним именем и путь, которого нет в дереве, не входят.
    """
    from db_pipeline.benchmark.graph.briefing import file_mentions

    found: list[str] = []
    for mention in file_mentions(text):
        matches = _paths_named(view, mention)
        if len(matches) != 1:
            continue
        path = matches[0]
        if path not in found:
            found.append(path)
    return found


@beartype
def _paths_named(view: GraphView, mention: str) -> list[str]:
    if mention == "" or ".." in mention:
        return []
    if "/" in mention:
        if _path_exists(view, mention):
            return [mention]
        return []
    suffix = "/" + mention
    escaped = suffix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    with view.lock:
        rows = view.conn.execute(
            "SELECT path FROM tree_entries WHERE commit_oid = ? AND "
            "(path = ? OR path LIKE ? ESCAPE '\\')",
            (view.base_sha, mention, "%" + escaped),
        ).fetchall()
    found: list[str] = []
    for row in rows:
        path = str(row["path"])
        if path == mention or path.endswith(suffix):
            if path not in found:
                found.append(path)
    return found


@beartype
def _rank_anchored(
    rows: list[sqlite3.Row],
    named_paths: list[str],
    command_names: list[str],
    identifiers: list[str],
) -> list[sqlite3.Row]:
    """Точная команда и файл из условия выше слова из чужого файла.

    ``restore`` в ``contrib/`` больше не обгоняет названный файл только
    потому, что путь короче по алфавиту.
    """
    named = set(named_paths)
    commands = set(command_names)
    known = set(identifiers)

    def key(row: sqlite3.Row) -> tuple[int, int, int, int, str, int]:
        path = str(row["path"])
        name = str(row["name"])
        command = 0 if name in commands else 1
        in_named = 0 if path in named else 1
        ident = 0 if name in known or name in commands else 1
        definition = 0 if str(row["detail"]) == "definition" else 1
        return (command, in_named, ident, definition, path, int(row["line"]))

    return sorted(rows, key=key)


@beartype
def _append_named_file(
    view: GraphView,
    path: str,
    text: str,
    seeds: list[str],
    evidence: list[dict[str, object]],
    unknowns: list[dict[str, object]],
    integration: list[dict[str, object]],
    candidate_units: list[dict[str, object]],
    seen_units: set[tuple[str, str, str]],
    already: int,
    include_paths: set[str],
) -> int:
    """Названный файл становится первой строкой карты, если его ещё нет."""
    key = ("File", path, path)
    if key not in seen_units:
        seen_units.add(key)
        fact: dict[str, object] = {
            "name": path.rsplit("/", 1)[-1],
            "kind": "File",
            "path": path,
            "line": 1,
            "end_line": 1,
            "revision": view.base_sha,
            "blob": _blob_of(view, path),
            "extractor": EXTRACTOR_VERSION,
            "confidence": 1.0,
            "reason": "named",
        }
        candidate_units.append(fact)
        if len(evidence) < EVIDENCE_CAP:
            evidence.append(fact)
    if path in include_paths:
        return already
    include_paths.add(path)
    return _resolve_includes(
        view,
        _blob_of(view, path),
        path,
        text,
        seeds,
        unknowns,
        integration,
        candidate_units,
        seen_units,
        already,
    )


@beartype
def _append_neighbors(
    view: GraphView,
    seed: sqlite3.Row,
    evidence: list[dict[str, object]],
    candidate_units: list[dict[str, object]],
    seen_units: set[tuple[str, str, str]],
) -> None:
    """Сосед в том же файле ниже точного имени и с пометкой, без своего обхода."""
    for row in _neighbor_rows(view, str(seed["name"]), str(seed["path"])):
        key = (str(row["kind"]), str(row["name"]), str(row["path"]))
        if key in seen_units or len(candidate_units) >= UNIT_CAP:
            continue
        seen_units.add(key)
        fact = _unit_fact(view, row, "neighbor")
        candidate_units.append(fact)
        if len(evidence) < EVIDENCE_CAP:
            evidence.append(fact)


@beartype
def _neighbor_rows(view: GraphView, name: str, path: str) -> list[sqlite3.Row]:
    token = _last_token(name).lower()
    if len(token) < 6 or path == "":
        return []
    with view.lock:
        rows = view.conn.execute(
            "SELECT u.blob_oid AS blob_oid, u.path AS path, u.name AS name, "
            "u.kind AS kind, u.line AS line, u.end_line AS end_line, "
            "u.confidence AS confidence, u.extractor AS extractor, u.detail AS detail "
            "FROM units u JOIN tree_entries t "
            "ON t.blob_oid = u.blob_oid AND t.path = u.path "
            "WHERE t.commit_oid = ? AND u.path = ? AND u.kind = 'Function' "
            "AND u.detail = 'definition' AND u.name != ? AND instr(lower(u.name), ?) > 0 "
            "ORDER BY u.line LIMIT 2",
            (view.base_sha, path, name, token),
        ).fetchall()
    return list(rows)


@beartype
def _last_token(name: str) -> str:
    split = _CAMEL_SPLIT_RE.sub(r"\1 \2", name)
    parts = [part for part in re.split(r"[^A-Za-z0-9]+", split) if part != ""]
    if len(parts) == 0:
        return ""
    return parts[-1]


@beartype
def _attach_ambiguous(
    view: GraphView,
    names: list[str],
    evidence: list[dict[str, object]],
    candidate_units: list[dict[str, object]],
    seen_units: set[tuple[str, str, str]],
) -> None:
    """До трёх похожих имён без единственного победителя в первой строке."""
    for name in names[:3]:
        row = _best_unit(view, name)
        if row is None:
            continue
        key = (str(row["kind"]), str(row["name"]), str(row["path"]))
        if key in seen_units:
            continue
        seen_units.add(key)
        fact = _unit_fact(view, row, "ambiguous")
        candidate_units.append(fact)
        if len(evidence) < EVIDENCE_CAP:
            evidence.append(fact)


@beartype
def _best_unit(view: GraphView, name: str) -> sqlite3.Row | None:
    with view.lock:
        rows = view.conn.execute(
            "SELECT u.blob_oid AS blob_oid, u.path AS path, u.name AS name, "
            "u.kind AS kind, u.line AS line, u.end_line AS end_line, "
            "u.confidence AS confidence, u.extractor AS extractor, u.detail AS detail "
            "FROM units u JOIN tree_entries t "
            "ON t.blob_oid = u.blob_oid AND t.path = u.path "
            "WHERE t.commit_oid = ? AND u.name = ? "
            "ORDER BY CASE WHEN u.detail = 'definition' THEN 0 ELSE 1 END, u.path, u.line "
            "LIMIT 1",
            (view.base_sha, name),
        ).fetchall()
    if len(rows) == 0:
        return None
    return cast("sqlite3.Row", rows[0])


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
