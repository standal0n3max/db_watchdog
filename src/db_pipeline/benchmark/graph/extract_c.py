"""Извлечение C/H: включения, прямые вызовы, типы и макросы.

Указатели на функции, порождённые символы и сложные макросы не разрешаются.
Такой вызов остаётся кандидатом с низкой уверенностью.
"""

from __future__ import annotations

import re

from beartype import beartype

from db_pipeline.benchmark.graph.facts import CALL_STOPLIST, EdgeFact, UnitFact
from db_pipeline.benchmark.graph.symbols import Symbol, scan_symbols

_INCLUDE_RE = re.compile(r'^\s*#\s*include\s*[<"]([^>"]+)[>"]')
_CALL_RE = re.compile(r"\b([A-Za-z_]\w*)\s*\(")
_IDENT_RE = re.compile(r"\b([A-Za-z_]\w*)\b")

_KIND = {
    "function": "Function",
    "macro": "Macro",
    "struct": "Struct",
    "union": "Union",
    "enum": "Enum",
    "typedef": "Typedef",
}

EXTRACTOR = "c-h"

_CALLS_PER_FUNCTION = 30
_MACROS_PER_FUNCTION = 8


@beartype
def extract_c(path: str, lines: list[str]) -> tuple[list[UnitFact], list[EdgeFact]]:
    """Узлы и рёбра одного ``.c`` или ``.h``."""
    symbols = scan_symbols(path, lines)
    units = [_file_unit(path, len(lines))]
    edges: list[EdgeFact] = []
    known_functions = {item.name for item in symbols if item.kind == "function"}
    known_types = {item.name for item in symbols if item.kind in ("struct", "union", "enum", "typedef")}
    known_macros = {item.name for item in symbols if item.kind == "macro"}
    for symbol in symbols:
        kind = _KIND.get(symbol.kind, "")
        if kind == "":
            continue
        units.append(_symbol_unit(symbol))
        edges.append(_define_edge(path, symbol, kind))
    edges.extend(_includes(path, lines))
    for symbol in symbols:
        if symbol.kind != "function" or not symbol.definition:
            continue
        edges.extend(_uses_type(symbol, lines, known_types))
        edges.extend(_uses_macro(symbol, lines, known_macros))
        edges.extend(_calls(symbol, lines, known_functions))
    return units, edges


@beartype
def _file_unit(path: str, total: int) -> UnitFact:
    end_line = total if total > 0 else 1
    return UnitFact(path, "File", 1, end_line, 1.0, "file", EXTRACTOR)


@beartype
def _symbol_unit(symbol: Symbol) -> UnitFact:
    kind = _KIND[symbol.kind]
    detail = "definition" if symbol.definition else "declaration"
    return UnitFact(symbol.name, kind, symbol.line, symbol.end_line, 0.95, detail, EXTRACTOR)


@beartype
def _define_edge(path: str, symbol: Symbol, kind: str) -> EdgeFact:
    rel = "DEFINES" if symbol.definition else "DECLARES"
    return EdgeFact("File", path, rel, kind, symbol.name, path, symbol.line, 0.95, 1, EXTRACTOR)


@beartype
def _includes(path: str, lines: list[str]) -> list[EdgeFact]:
    found: list[EdgeFact] = []
    for index, line in enumerate(lines, start=1):
        match = _INCLUDE_RE.match(line)
        if match is None:
            continue
        header = match.group(1).strip()
        if header == "":
            continue
        found.append(
            EdgeFact("File", path, "INCLUDES", "File", header, header, index, 0.9, 0, EXTRACTOR)
        )
    return found


@beartype
def _uses_type(symbol: Symbol, lines: list[str], known_types: set[str]) -> list[EdgeFact]:
    signature = _signature(symbol, lines)
    found: list[EdgeFact] = []
    seen: set[str] = set()
    for match in _IDENT_RE.finditer(signature):
        name = match.group(1)
        if name not in known_types or name in seen:
            continue
        seen.add(name)
        found.append(
            EdgeFact(
                "Function",
                symbol.name,
                "USES_TYPE",
                "Typedef",
                name,
                "",
                symbol.line,
                0.9,
                1,
                EXTRACTOR,
            )
        )
    return found


@beartype
def _uses_macro(symbol: Symbol, lines: list[str], known_macros: set[str]) -> list[EdgeFact]:
    body = lines[symbol.line - 1 : symbol.end_line]
    found: list[EdgeFact] = []
    seen: set[str] = set()
    for line_offset, line in enumerate(body):
        for match in _IDENT_RE.finditer(line):
            name = match.group(1)
            if name not in known_macros or name in seen or name in CALL_STOPLIST:
                continue
            seen.add(name)
            found.append(
                EdgeFact(
                    "Function",
                    symbol.name,
                    "USES_MACRO",
                    "Macro",
                    name,
                    "",
                    symbol.line + line_offset,
                    0.85,
                    1,
                    EXTRACTOR,
                )
            )
            if len(found) >= _MACROS_PER_FUNCTION:
                return found
    return found


@beartype
def _calls(symbol: Symbol, lines: list[str], known_functions: set[str]) -> list[EdgeFact]:
    body = lines[symbol.line - 1 : symbol.end_line]
    found: list[EdgeFact] = []
    seen: set[str] = set()
    for line_offset, line in enumerate(body):
        pointer = "(*" in line
        for match in _CALL_RE.finditer(line):
            name = match.group(1)
            if name == symbol.name or name in seen or name in CALL_STOPLIST:
                continue
            if name in {
                "if",
                "for",
                "while",
                "switch",
                "return",
                "sizeof",
                "defined",
            }:
                continue
            seen.add(name)
            # Неизвестное имя — не кандидат: иначе каждый идентификатор с
            # скобкой раздувает индекс. Кандидат остаётся только у (*указатель).
            if name not in known_functions and not pointer:
                continue
            if pointer or name not in known_functions:
                confidence = 0.35
                resolved = 0
            else:
                confidence = 0.95
                resolved = 1
            found.append(
                EdgeFact(
                    "Function",
                    symbol.name,
                    "CALLS",
                    "Function",
                    name,
                    "",
                    symbol.line + line_offset,
                    confidence,
                    resolved,
                    EXTRACTOR,
                )
            )
            if len(found) >= _CALLS_PER_FUNCTION:
                return found
    return found


@beartype
def _signature(symbol: Symbol, lines: list[str]) -> str:
    start = max(0, symbol.line - 3)
    end = min(len(lines), symbol.line + 2)
    return "\n".join(lines[start:end])
