"""Поверхности P1: каталог, грамматика, GUC, сборка и расписание тестов.

Совместное изменение файлов в коммитах сюда не входит: это отдельное
свидетельство ``tests_to_code``, а не статическая связь.
"""

from __future__ import annotations

import re

from beartype import beartype

from db_pipeline.benchmark.graph.extract_c import extract_c
from db_pipeline.benchmark.graph.extract_proc import extract_proc
from db_pipeline.benchmark.graph.facts import EdgeFact, UnitFact
from db_pipeline.benchmark.graph.symbols import is_test_path

_FIELD_RE = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)\s*=>\s*'([^']*)'")
_RECORD_RE = re.compile(r"\{([^{}]*)\}", re.DOTALL)
_GUC_RE = re.compile(
    r"\bDefineCustom(?:Bool|Int|Real|String|Enum)Variable\s*\(\s*\"([^\"]+)\""
)
_RULE_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)\s*:", re.MULTILINE)
_LEX_RE = re.compile(r"^%x\s+([A-Za-z_][A-Za-z0-9_]*)", re.MULTILINE)
_C_CALL_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\s*\(")
_SQL_FUNC_RE = re.compile(r"<function>([a-z_][a-z0-9_]{2,})</function>")
_OBJ_RE = re.compile(r"\b([A-Za-z0-9_./+-]+)\.o\b")
_SCHED_RE = re.compile(r"^test:\s*(\S+)", re.MULTILINE)

_CATALOG_FILES = frozenset(
    {
        "pg_operator.dat",
        "pg_cast.dat",
        "pg_type.dat",
        "pg_amop.dat",
        "pg_amproc.dat",
    }
)

_RULE_SKIP = frozenset({"error", "yyerrok"})
_CALL_SKIP = frozenset(
    {
        "if",
        "for",
        "while",
        "switch",
        "return",
        "sizeof",
        "defined",
        "error",
        "yyerrok",
        "yyerror",
        "yylex",
        "yyparse",
        "YYERROR",
        "YYABORT",
        "YYACCEPT",
    }
)
_GRAMMAR_CALL_CAP = 200
_SGML_FUNC_CAP = 80


@beartype
def extract_file(path: str, text: str) -> tuple[list[UnitFact], list[EdgeFact]]:
    """Выбирает один явный разборщик по пути. Общего метапарсера нет."""
    lines = text.splitlines()
    name = path.rsplit("/", 1)[-1]
    if path.endswith((".c", ".h")):
        units, edges = extract_c(path, lines)
        extra_units, extra_edges = extract_guc(path, text)
        units.extend(extra_units)
        edges.extend(extra_edges)
    elif name == "pg_proc.dat":
        units, edges = extract_proc(path, text)
    elif name in _CATALOG_FILES:
        units, edges = extract_catalog(path, text)
    elif path.endswith(".y"):
        units, edges = extract_grammar(path, text, "grammar")
    elif path.endswith(".l"):
        units, edges = extract_grammar(path, text, "lexer")
    elif path.startswith("doc/src/sgml/func/") and path.endswith(".sgml"):
        units, edges = extract_sgml_funcs(path, text)
    elif name in ("Makefile", "meson.build"):
        units, edges = extract_build(path, text)
    elif name.endswith("_schedule") or name.endswith(".schedule"):
        units, edges = extract_schedule(path, text)
    else:
        units = [_file(path, lines)]
        edges = []
    if is_test_path(path):
        units.append(UnitFact(name, "Test", 1, max(1, len(lines)), 0.9, "test-path", "test-path"))
    return units, edges


@beartype
def extract_guc(path: str, text: str) -> tuple[list[UnitFact], list[EdgeFact]]:
    """Регистрации ``DefineCustom*Variable``."""
    units: list[UnitFact] = []
    edges: list[EdgeFact] = []
    for match in _GUC_RE.finditer(text):
        guc = match.group(1)
        line = text.count("\n", 0, match.start()) + 1
        units.append(UnitFact(guc, "GUC", line, line, 0.9, "define-custom", "guc"))
        edges.append(
            EdgeFact("File", path, "EXPOSES", "GUC", guc, path, line, 0.9, 1, "guc")
        )
    return units, edges


@beartype
def extract_catalog(path: str, text: str) -> tuple[list[UnitFact], list[EdgeFact]]:
    """Операторы, типы, приведения и access method из ``.dat``."""
    units = [_file(path, text.splitlines())]
    edges: list[EdgeFact] = []
    name = path.rsplit("/", 1)[-1]
    for record in _RECORD_RE.finditer(text):
        fields = dict(_FIELD_RE.findall(record.group(1)))
        line = text.count("\n", 0, record.start()) + 1
        if name == "pg_operator.dat" and fields.get("oprname", "") != "":
            opr = fields["oprname"]
            code = fields.get("oprcode", "")
            units.append(UnitFact(opr, "Operator", line, line, 0.9, "oprname", "catalog"))
            edges.append(
                EdgeFact("File", path, "EXPOSES", "Operator", opr, path, line, 0.9, 1, "catalog")
            )
            if code != "":
                edges.append(
                    EdgeFact(
                        "Operator", opr, "USES_CATALOG", "Function", code, "", line, 0.85, 0, "catalog"
                    )
                )
        elif name == "pg_type.dat" and fields.get("typname", "") != "":
            typ = fields["typname"]
            units.append(UnitFact(typ, "Typedef", line, line, 0.85, "typname", "catalog"))
            edges.append(
                EdgeFact("File", path, "EXPOSES", "Typedef", typ, path, line, 0.85, 1, "catalog")
            )
        elif name == "pg_cast.dat" and fields.get("castfunc", "") != "":
            castfunc = fields["castfunc"]
            units.append(UnitFact(castfunc, "Function", line, line, 0.7, "castfunc", "catalog"))
            edges.append(
                EdgeFact(
                    "File", path, "USES_CATALOG", "Function", castfunc, "", line, 0.7, 0, "catalog"
                )
            )
        elif name in ("pg_amop.dat", "pg_amproc.dat"):
            label = fields.get("amproc") or fields.get("amopopr") or fields.get("amopfamily") or ""
            if label == "":
                continue
            units.append(UnitFact(label, "AccessMethodEntry", line, line, 0.75, name, "catalog"))
            edges.append(
                EdgeFact(
                    "File",
                    path,
                    "EXPOSES",
                    "AccessMethodEntry",
                    label,
                    path,
                    line,
                    0.75,
                    1,
                    "catalog",
                )
            )
    return units, edges


@beartype
def extract_grammar(path: str, text: str, source: str) -> tuple[list[UnitFact], list[EdgeFact]]:
    """Правила bison и стартовые условия flex. Уверенность намеренно ниже 0.8."""
    units = [_file(path, text.splitlines())]
    edges: list[EdgeFact] = []
    pattern = _RULE_RE if source == "grammar" else _LEX_RE
    seen: set[str] = set()
    for match in pattern.finditer(text):
        rule = match.group(1)
        if rule in _RULE_SKIP or rule in seen:
            continue
        seen.add(rule)
        line = text.count("\n", 0, match.start()) + 1
        units.append(UnitFact(rule, "GrammarRule", line, line, 0.7, source, source))
        edges.append(
            EdgeFact(
                "File",
                path,
                "IMPLEMENTS_GRAMMAR",
                "GrammarRule",
                rule,
                path,
                line,
                0.7,
                0,
                source,
            )
        )
        if len(seen) >= 80:
            break
    if source == "grammar":
        units, edges = _grammar_calls(path, text, units, edges)
    return units, edges


@beartype
def _grammar_calls(
    path: str,
    text: str,
    units: list[UnitFact],
    edges: list[EdgeFact],
) -> tuple[list[UnitFact], list[EdgeFact]]:
    """Упоминание C-имени в действии bison — ребро к ``Function``, не правило.

    Берутся имена с ``_`` или внутренней заглавной. Потолок на файл, чтобы
    ``gram.y`` не раздувал индекс.
    """
    seen: set[str] = set()
    for match in _C_CALL_RE.finditer(text):
        name = match.group(1)
        if name in _CALL_SKIP or name in seen or name.startswith("yy"):
            continue
        internal_upper = any(char.isupper() for char in name[1:])
        if "_" not in name and not internal_upper:
            continue
        seen.add(name)
        line = text.count("\n", 0, match.start()) + 1
        edges.append(
            EdgeFact("File", path, "CALLS", "Function", name, "", line, 0.6, 0, "grammar")
        )
        if len(seen) >= _GRAMMAR_CALL_CAP:
            break
    return units, edges


@beartype
def extract_sgml_funcs(path: str, text: str) -> tuple[list[UnitFact], list[EdgeFact]]:
    """Имена из ``<function>`` в ``doc/src/sgml/func``. Потолок на файл."""
    units = [_file(path, text.splitlines())]
    edges: list[EdgeFact] = []
    seen: set[str] = set()
    for match in _SQL_FUNC_RE.finditer(text):
        name = match.group(1)
        if name in seen:
            continue
        seen.add(name)
        line = text.count("\n", 0, match.start()) + 1
        units.append(UnitFact(name, "SqlFunction", line, line, 0.75, "sgml-function", "sgml"))
        edges.append(
            EdgeFact("File", path, "EXPOSES", "SqlFunction", name, path, line, 0.75, 1, "sgml")
        )
        if len(seen) >= _SGML_FUNC_CAP:
            break
    return units, edges


@beartype
def extract_build(path: str, text: str) -> tuple[list[UnitFact], list[EdgeFact]]:
    """Цели ``*.o`` из Makefile или meson. Путь ``.c`` — догадка, не факт дерева."""
    units = [_file(path, text.splitlines()), UnitFact(path, "BuildTarget", 1, 1, 0.8, "makefile", "build")]
    edges = [
        EdgeFact("File", path, "EXPOSES", "BuildTarget", path, path, 1, 0.8, 1, "build")
    ]
    directory = path.rsplit("/", 1)[0] if "/" in path else ""
    seen: set[str] = set()
    for match in _OBJ_RE.finditer(text):
        obj = match.group(1)
        if obj in seen:
            continue
        seen.add(obj)
        relative = obj[:-2] + ".c" if obj.endswith(".o") else f"{obj}.c"
        guess = f"{directory}/{relative}" if directory != "" else relative
        line = text.count("\n", 0, match.start()) + 1
        units.append(UnitFact(guess, "File", line, line, 0.6, "object", "build"))
        edges.append(
            EdgeFact("BuildTarget", path, "BUILT_IN", "File", guess, guess, line, 0.6, 0, "build")
        )
        edges.append(
            EdgeFact(
                "File",
                guess,
                "DEPENDS_ON_BUILD_TARGET",
                "BuildTarget",
                path,
                path,
                line,
                0.6,
                0,
                "build",
            )
        )
        if len(seen) >= 40:
            break
    return units, edges


@beartype
def extract_schedule(path: str, text: str) -> tuple[list[UnitFact], list[EdgeFact]]:
    """Статическая связь расписания и имени теста. Это не co-change."""
    units = [_file(path, text.splitlines())]
    edges: list[EdgeFact] = []
    for match in _SCHED_RE.finditer(text):
        test = match.group(1)
        line = text.count("\n", 0, match.start()) + 1
        units.append(UnitFact(test, "Test", line, line, 0.9, "schedule", "schedule"))
        edges.append(
            EdgeFact(
                "File",
                path,
                "TESTED_BY_STATIC",
                "Test",
                test,
                "",
                line,
                0.9,
                1,
                "schedule",
            )
        )
    return units, edges


@beartype
def _file(path: str, lines: list[str]) -> UnitFact:
    return UnitFact(path, "File", 1, max(1, len(lines)), 1.0, "file", "file")
