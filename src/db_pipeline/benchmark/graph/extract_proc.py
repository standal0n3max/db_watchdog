"""Разбор ``pg_proc.dat``: SQL-имя, ``prosrc`` и флаги.

Поддерживается форма PostgreSQL 10+ (``proname => '...'``). Старая строка
``DATA(insert OID = ...)`` даёт только кандидата.
"""

from __future__ import annotations

import re

from beartype import beartype

from db_pipeline.benchmark.graph.facts import EdgeFact, UnitFact

EXTRACTOR = "pg_proc"

_RECORD_RE = re.compile(r"\{([^{}]*)\}", re.DOTALL)
_FIELD_RE = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)\s*=>\s*'([^']*)'")
_DATA_RE = re.compile(r"DATA\(insert OID = \d+ \(([^)]*)\)")
_TOKEN_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


@beartype
def extract_proc(path: str, text: str) -> tuple[list[UnitFact], list[EdgeFact]]:
    """Узлы каталога и рёбра ``REGISTERS`` / ``EXPOSES``."""
    units = [UnitFact(path, "File", 1, max(1, text.count("\n") + 1), 1.0, "file", EXTRACTOR)]
    edges: list[EdgeFact] = []
    for record in _RECORD_RE.finditer(text):
        fields = dict(_FIELD_RE.findall(record.group(1)))
        proname = fields.get("proname", "")
        prosrc = fields.get("prosrc", "")
        if proname == "":
            continue
        line = text.count("\n", 0, record.start()) + 1
        flags = _flags(fields)
        _add_proc(path, units, edges, proname, prosrc, line, 0.98 if prosrc != "" else 0.5, flags)
    for match in _DATA_RE.finditer(text):
        tokens = _TOKEN_RE.findall(match.group(1))
        if len(tokens) == 0:
            continue
        proname = tokens[0]
        prosrc = proname if proname in tokens[1:] else ""
        line = text.count("\n", 0, match.start()) + 1
        _add_proc(path, units, edges, proname, prosrc, line, 0.55, "data-insert")
    return units, edges


@beartype
def _flags(fields: dict[str, str]) -> str:
    kept = ("provolatile", "proisstrict", "proretset", "proparallel")
    parts = [f"{name}={fields[name]}" for name in kept if fields.get(name, "") != ""]
    argtypes = fields.get("proargtypes", "")
    rettype = fields.get("prorettype", "")
    if rettype != "":
        parts.append(f"prorettype={rettype}")
    if argtypes != "":
        parts.append(f"proargtypes={argtypes}")
    return ",".join(parts)


@beartype
def _add_proc(
    path: str,
    units: list[UnitFact],
    edges: list[EdgeFact],
    proname: str,
    prosrc: str,
    line: int,
    confidence: float,
    detail: str,
) -> None:
    units.append(UnitFact(proname, "SqlFunction", line, line, confidence, detail, EXTRACTOR))
    units.append(UnitFact(proname, "CatalogEntry", line, line, confidence, detail, EXTRACTOR))
    edges.append(
        EdgeFact(
            "File",
            path,
            "EXPOSES",
            "SqlFunction",
            proname,
            path,
            line,
            confidence,
            1,
            EXTRACTOR,
        )
    )
    if prosrc == "":
        edges.append(
            EdgeFact(
                "SqlFunction",
                proname,
                "REGISTERS",
                "Function",
                proname,
                "",
                line,
                0.4,
                0,
                EXTRACTOR,
            )
        )
        return
    units.append(UnitFact(prosrc, "Function", line, line, confidence, "prosrc", EXTRACTOR))
    edges.append(
        EdgeFact(
            "SqlFunction",
            proname,
            "REGISTERS",
            "Function",
            prosrc,
            "",
            line,
            confidence,
            1 if confidence >= 0.9 else 0,
            EXTRACTOR,
        )
    )
