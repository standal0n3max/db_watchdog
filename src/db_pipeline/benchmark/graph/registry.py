"""Единый перечень MCP-инструментов графа.

Сервер, промпт, coverage, канарейка и probe берут имена отсюда, а не из
своих копий списка.
"""

from __future__ import annotations

from beartype import beartype

# Алфавитный порядок: probe сравнивает список инструментов как отсортированный.
TOOL_NAMES: tuple[str, ...] = (
    "characterize_change",
    "find_code_symbols",
    "find_error_origin",
    "read_versioned_source",
    "search_git_history",
    "similar_fixes",
    "symbol_history",
    "tests_to_code",
)


@beartype
def prefixed_tool_list() -> str:
    """Имена в форме OpenCode: префикс сервера ``graph_``."""
    return ", ".join(f"graph_{name}" for name in TOOL_NAMES)
