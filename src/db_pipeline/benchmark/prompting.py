"""Тексты промпта benchmark и сборка абзаца graph-руки.

Вариант меняет только короткую рамку. Bare получает постановку задачи без
абзаца про историю. Имена инструментов пишутся с префиксом ``graph_``.
"""

from __future__ import annotations

import hashlib

from beartype import beartype

from db_pipeline.benchmark import tasks as task_rules
from db_pipeline.benchmark.graph.registry import prefixed_tool_list

GRAPH_MODES = ("graph",)

# Варианты абзаца промпта про историю. ``directive`` — нейтральная рамка
# «graph tools are available» без требования звать инструменты до правки;
# ``situational`` оставляет ту же сводку и те же имена, но просит начать
# правку, как только причина локализована. ``no_commit`` говорит, что
# коммита с этой задачей в истории нет: его ищут ``git log`` и
# ``graph_search_git_history``, хотя история оборвана на ``base_sha``.
# ``plan_first`` — третий режим того же graph. Сначала план, затем
# обязательный ``graph_characterize_change``, затем правка и видимая
# проверка. Контейнер, отсечка ``base_sha`` и скрытые тесты после
# остановки те же.
PROMPT_DIRECTIVE = "directive"
PROMPT_SITUATIONAL = "situational"
PROMPT_NO_COMMIT = "no_commit"
PROMPT_PLAN_FIRST = "plan_first"
PROMPT_VARIANTS = (
    PROMPT_DIRECTIVE,
    PROMPT_SITUATIONAL,
    PROMPT_NO_COMMIT,
    PROMPT_PLAN_FIRST,
)
GRAPH_FRAME = "Graph tools are available."
NO_COMMIT_FRAME = (
    "The commit that implements this task is not in the repository history. "
    "git log and history search will not find it. "
    "Write the change from the task statement. "
    "Past fixes of other problems may still be consulted."
)
PLAN_FIRST_FRAME = (
    "Write a plan before any edit. "
    "The plan names the files and the code units. "
    "Fill in code only after the plan. "
    "Before editing, call graph_characterize_change. "
    "That call is required and covers declarations, catalog entries, "
    "includes, calls, and registration. "
    "A briefing section does not replace it. "
    "Do not start by searching the repository history for this task's commit. "
    "After the edit, run the checks you can see: the build, the kernel coding "
    "rules, and tests you can launch yourself. "
    "Hidden tests stay outside this session."
)

# Пилот фиксирует нейтральную форму. Ситуативная остаётся флагом.
PROMPT_DEFAULT = PROMPT_DIRECTIVE

# Имена в форме, в которой их регистрирует OpenCode: префикс сервера ``graph_``.
_GRAPH_TOOL_NAMES = prefixed_tool_list()


@beartype
def _prompt(
    public: dict[str, object],
    mode: str,
    variant: str = PROMPT_DIRECTIVE,
    briefing: str = "",
) -> str:
    """Строит промпт. Для graph добавляет сводку и имена инструментов ``graph_*``.

    Сводка уже посчитана оркестратором на отсечке задачи. Вариант меняет только
    короткую рамку: директива называет инструменты доступными и не требует
    звать их до правки, ситуативная разрешает начать правку сразу после
    локализации. ``plan_first`` просит сначала план, затем обязательный
    ``graph_characterize_change``, затем правку и видимую проверку.
    """
    text = task_rules.build_prompt(public)
    if mode not in GRAPH_MODES:
        return text
    return text + _history_paragraph(variant, briefing)


@beartype
def stamp_prompt(record: dict[str, object], prompt: str) -> None:
    """Сохраняет точный промпт агента и его SHA-256."""
    record["agent_prompt"] = prompt
    record["agent_prompt_sha256"] = hashlib.sha256(prompt.encode("utf-8")).hexdigest()


@beartype
def _frame_sentence(variant: str) -> str:
    """Короткая рамка, которая попадает в manifest прогона."""
    if variant == PROMPT_SITUATIONAL:
        return "History tools are available when you need them."
    if variant == PROMPT_NO_COMMIT:
        return NO_COMMIT_FRAME
    if variant == PROMPT_PLAN_FIRST:
        return PLAN_FIRST_FRAME
    return GRAPH_FRAME


@beartype
def _history_paragraph(variant: str, briefing: str) -> str:
    """Сводка графа и короткий абзац с именами ``graph_*``."""
    names = f"Call them by these names: {_GRAPH_TOOL_NAMES}."
    if variant == PROMPT_SITUATIONAL:
        frame = (
            "\n\nHistory tools are available when you need them. "
            + names
            + " Start editing as soon as you have localized the cause."
        )
    elif variant == PROMPT_NO_COMMIT:
        frame = "\n\n" + GRAPH_FRAME + " " + names + " " + NO_COMMIT_FRAME
    elif variant == PROMPT_PLAN_FIRST:
        frame = "\n\n" + PLAN_FIRST_FRAME + " " + names
    else:
        frame = "\n\n" + GRAPH_FRAME + " " + names
    if briefing.strip() == "":
        return frame
    return "\n\nGraph briefing, computed before the first step:\n" + briefing + frame
