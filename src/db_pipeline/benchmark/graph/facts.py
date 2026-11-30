"""Типы фактов типизированного графа.

Факт хранится на ``blob_oid`` и пути, как символы. Коммит находится через
``tree_entries``: один blob может входить в несколько ревизий до отсечки.
"""

from __future__ import annotations

from dataclasses import dataclass

from beartype import beartype

# pg-typed-2: семена из слов, каталожные пути, обратный hop,
# вызовы C из .y и справочник doc/src/sgml/func.
EXTRACTOR_VERSION = "pg-typed-2"

UNIT_KINDS = frozenset(
    {
        "File",
        "Function",
        "Macro",
        "Struct",
        "Union",
        "Enum",
        "Typedef",
        "CatalogEntry",
        "SqlFunction",
        "Test",
        "BuildTarget",
        "GrammarRule",
        "GUC",
        "Operator",
        "AccessMethodEntry",
    }
)

EDGE_RELS = frozenset(
    {
        "DEFINES",
        "DECLARES",
        "INCLUDES",
        "CALLS",
        "USES_TYPE",
        "USES_MACRO",
        "REGISTERS",
        "EXPOSES",
        "BUILT_IN",
        "TESTED_BY_STATIC",
        "IMPLEMENTS_GRAMMAR",
        "USES_CATALOG",
        "DEPENDS_ON_BUILD_TARGET",
    }
)

# Общие вызовы ядра: обход ChangeMap их не разворачивает.
CALL_STOPLIST = frozenset(
    {
        "palloc",
        "palloc0",
        "repalloc",
        "pfree",
        "ereport",
        "elog",
        "Assert",
        "AssertMacro",
        "errmsg",
        "errdetail",
        "errhint",
        "errcontext",
        "MemoryContextAlloc",
        "pstrdup",
        "pnstrdup",
        "PG_FUNCTION_INFO_V1",
        "PG_RETURN_VOID",
        "PG_RETURN_NULL",
        "PG_GETARG_DATUM",
    }
)


@beartype
@dataclass(frozen=True)
class UnitFact:
    """Узел, извлечённый из одного файла."""

    name: str
    kind: str
    line: int
    end_line: int
    confidence: float
    detail: str
    extractor: str


@beartype
@dataclass(frozen=True)
class EdgeFact:
    """Ребро внутри одного файла. ``resolved=0`` — кандидат, не точная связь."""

    src_kind: str
    src_name: str
    rel: str
    dst_kind: str
    dst_name: str
    dst_path: str
    line: int
    confidence: float
    resolved: int
    extractor: str
