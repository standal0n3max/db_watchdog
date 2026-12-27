"""Обход истории ``--harvest``: окно, курсор и записи о сбоях коммита.

Закреплённый путь и счётчик трёх отказов сюда не входят. Экземпляр для
датасета готов после оракула. Сбой подготовки окна остаётся ``harvest_failed``.
"""

from __future__ import annotations

from pathlib import Path

from beartype import beartype

from db_pipeline.config import load_cores, require_core
from db_pipeline.decisions import ensure_decisions
from db_pipeline.errors import PipelineError
from db_pipeline.git_ops import ensure_origin_branch, harvest_window, pr_number_from_subject
from db_pipeline.journal import (
    create_journal,
    harvest_known_shas,
    pending_without_oracle,
    read_journal,
    update_journal,
    write_json,
)
from db_pipeline.parsing import as_dict, load_json_file
from db_pipeline.paths import resolve_data
from db_pipeline.stages import (
    StageResult,
    _blank,  # pyright: ignore[reportPrivateUsage]
    _clone_path,  # pyright: ignore[reportPrivateUsage]
    _fail,  # pyright: ignore[reportPrivateUsage]
    _now,  # pyright: ignore[reportPrivateUsage]
    compile_stage,
    fetch_change,
    filter_stage,
    verify_stage,
    write_record,
)


@beartype
def run_harvest(
    data: Path | None = None,
    core_id: str = "duckdb",
    scan: int = 40,
    accept: int = 1,
    oracle_budget: int = 0,
) -> StageResult:
    # Закреплённый путь и счётчик трёх отказов сюда не входят.
    # OpenCode не вызывается: экземпляр для датасета готов после оракула.
    # Подготовка окна ловится отдельно: её сбой по-прежнему harvest_failed.
    root = resolve_data(data)
    ensure_decisions(root)
    summary = _blank()
    summary["repository_id"] = core_id
    try:
        core = require_core(load_cores(), core_id)
        if not core.enabled:
            raise PipelineError("harvest", f"ядро {core.id} выключено")
        if len(core.sql_code_prefixes) == 0 or len(core.sql_test_prefixes) == 0:
            raise PipelineError("harvest", "в конфиге нет префиксов ядра")
        clone = _clone_path(root, core)
        ensure_origin_branch(core, clone)
        cursor = read_cursor(root, core.id)
        window = harvest_window(clone, core, harvest_known_shas(root), cursor, scan)
    except (PipelineError, OSError, ValueError) as exc:
        _fail(summary, "harvest_failed", str(exc))
        return write_record(summary, root)
    if len(window) == 0:
        _fail(summary, "empty_window", "в окне нет новых коммитов")
        return write_record(summary, root)
    accepted = 0
    builds = 0
    last = summary
    for sha, subject in window:
        try:
            if oracle_budget > 0 and builds >= oracle_budget:
                last["detail"] = f"потолок сборок {builds}, принято {accepted}"
                if last["status"] != "verified":
                    _fail(last, "oracle_budget", "потолок сборок за этот запуск")
                return write_record(last, root)
            state = _ready_harvest(core.id, sha, subject)
            state = fetch_change(state, root)
            if state["status"] != "ready":
                _journal_fetch_failure(root, state)
                write_cursor(root, core.id, sha)
                last = write_record(state, root)
                continue
            state = filter_stage(state, root)
            state = compile_stage(state, root)
            if state["status"] == "accepted":
                builds += 1
                state = verify_stage(state, root)
                if state["status"] == "verified":
                    accepted += 1
            last = write_record(state, root)
            write_cursor(root, core.id, sha)
            if accepted >= accept:
                break
        except (PipelineError, OSError, ValueError) as exc:
            last = _record_commit_failure(root, core.id, sha, subject, exc)
            write_cursor(root, core.id, sha)
    last["detail"] = f"просмотрено {len(window)}, принято {accepted}, сборок {builds}"
    return write_record(last, root)


@beartype
def read_cursor(root: Path, core_id: str) -> str:
    path = root / "cursors" / f"{core_id}.json"
    if not path.is_file():
        return ""
    raw = as_dict(load_json_file(path), "cursor")
    value = raw.get("sha")
    if not isinstance(value, str):
        return ""
    return value


@beartype
def write_cursor(root: Path, core_id: str, sha: str) -> None:
    if sha == "":
        return
    write_json(root / "cursors" / f"{core_id}.json", {"sha": sha})


@beartype
def _ready_harvest(core_id: str, sha: str, subject: str) -> StageResult:
    state = _blank()
    state["status"] = "ready"
    state["repository_id"] = core_id
    state["sha"] = sha
    state["detail"] = "harvest"
    if core_id == "duckdb":
        number = pr_number_from_subject(subject)
        if number is not None:
            state["pr_number"] = str(number)
    return state


@beartype
def _record_commit_failure(
    root: Path,
    core_id: str,
    sha: str,
    subject: str,
    exc: PipelineError | OSError | ValueError,
) -> StageResult:
    # Код harvest_failed сюда не ставится: из-за него очередь в _sequence_stopped кончается.
    state = _ready_harvest(core_id, sha, subject)
    if isinstance(exc, PipelineError) and exc.reason_code != "harvest_failed":
        _fail(state, exc.reason_code, exc.reason)
    elif isinstance(exc, PipelineError):
        _fail(state, "commit_failed", exc.reason)
    else:
        _fail(state, "commit_failed", str(exc))
    existing = read_journal(root, sha)
    fields: dict[str, object] = {
        "decision": "reject",
        "reason_code": state["reason_code"],
        "reason": state["reason"],
        "oracle_status": "skipped",
        "oracle_reason": state["reason"],
    }
    if existing is None:
        create_journal(
            root,
            {
                "sha": sha,
                "repository_id": state["repository_id"],
                "instance_id": "",
                "pr_number": state["pr_number"],
                "sample": "",
                "recorded_at": _now(),
                **fields,
            },
        )
    elif pending_without_oracle(existing):
        update_journal(root, sha, fields)
    return write_record(state, root)


@beartype
def _journal_fetch_failure(root: Path, state: StageResult) -> None:
    sha = state["sha"]
    if sha == "" or read_journal(root, sha) is not None:
        return
    create_journal(
        root,
        {
            "sha": sha,
            "repository_id": state["repository_id"],
            "decision": "reject",
            "reason_code": state["reason_code"],
            "reason": state["reason"],
            "instance_id": "",
            "pr_number": state["pr_number"],
            "sample": "",
            "recorded_at": _now(),
            "oracle_status": "skipped",
            "oracle_reason": "",
        },
    )
