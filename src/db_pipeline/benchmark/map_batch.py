"""Прогон одной модели на dev+tune: сводка без карты и сводка с картой.

Обе руки — режим ``graph``. Отличаются только тем, попадает ли секция
карты изменений в текст сводки. Holdout сюда не входит. Checkpoint
позволяет продолжить оборванную партию тем же ярлыком.

Вариант ``plan_first`` — тот же режим graph: сначала план, затем
обязательная характеризация, затем правка и видимая проверка. Контейнер,
отсечка ``base_sha`` и скрытые тесты после остановки не меняются.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

from beartype import beartype

from db_pipeline.benchmark import paths
from db_pipeline.benchmark import runner
from db_pipeline.benchmark import session as smoke_session
from db_pipeline.benchmark.config import BenchmarkConfig, load_config
from db_pipeline.benchmark.graph import retrieval as retrieval_module
from db_pipeline.benchmark.graph import split as split_module
from db_pipeline.errors import PipelineError

ARM_CURRENT = "current"
ARM_TYPED = "typed"
ARMS = (ARM_CURRENT, ARM_TYPED)


@beartype
@dataclass
class MapSlot:
    """Одна рука одной задачи. Состояние пишется в checkpoint."""

    task: str
    arm: str
    state: str = "pending"
    passed: bool = False
    trace_id: str = ""
    error: str = ""
    first_edit: int = -1


@beartype
def dev_tune_names(data: Path | None) -> list[str]:
    """Те же 20 задач, что и офлайн-отчёт: dev, затем tune."""
    split = split_module.derive_split(data)
    return list(split["dev"]) + list(split["tune"])


@beartype
def normalize_task(value: str) -> str:
    """Короткий sha из 12 символов дополняется до имени задачи."""
    if len(value) == 12:
        return f"postgres__{value}"
    return value


@beartype
def resolve_names(tasks: list[str], data: Path | None) -> list[str]:
    """Явный список либо все dev+tune. Holdout сюда не попадает."""
    if len(tasks) == 0:
        return dev_tune_names(data)
    allowed = set(dev_tune_names(data))
    names = [normalize_task(value) for value in tasks]
    unknown = [name for name in names if name not in allowed]
    if len(unknown) > 0:
        raise PipelineError("map-run", f"задача не из dev+tune: {unknown[0]}")
    return names


@beartype
def resolve_arms(arm: str) -> tuple[str, ...]:
    """``both`` оставляет чередование рук. Одна рука — только она."""
    if arm == "both":
        return ARMS
    if arm not in ARMS:
        raise PipelineError("map-run", f"рука {arm} неизвестна")
    return (arm,)


@beartype
def parse_slot(value: str) -> tuple[str, str]:
    """Пара ``задача:рука`` для смешанного списка, когда руки разные."""
    task, separator, arm = value.partition(":")
    if separator != ":" or arm not in ARMS or task.strip() == "":
        raise PipelineError("map-run", f"слот {value} должен быть задача:current или задача:typed")
    return task.strip(), arm


@beartype
def build_slots(names: list[str], arms: tuple[str, ...] = ARMS) -> list[MapSlot]:
    """Чётная задача начинает без карты, нечётная — с картой.

    Одна рука не чередуется: у каждой задачи только она.
    """
    slots: list[MapSlot] = []
    for index, name in enumerate(names):
        order = arms if arms != ARMS else (ARMS if index % 2 == 0 else (ARM_TYPED, ARM_CURRENT))
        for arm in order:
            slots.append(MapSlot(task=name, arm=arm))
    return slots


@beartype
def checkpoint_path(data: Path | None, label: str) -> Path:
    return paths.reports_dir(data) / f"map-{label}.checkpoint.json"


@beartype
def _save(target: Path, payload: dict[str, object]) -> None:
    paths.write_atomic(
        target, json.dumps(payload, ensure_ascii=False, indent=2) + "\n"
    )


@beartype
def _load_done(target: Path) -> dict[tuple[str, str], MapSlot]:
    if not target.is_file():
        return {}
    loaded: object = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise PipelineError("map-run", "checkpoint повреждён")
    raw = cast("dict[str, object]", loaded)
    rows_obj = raw.get("slots")
    if not isinstance(rows_obj, list):
        raise PipelineError("map-run", "в checkpoint нет слотов")
    rows = cast("list[object]", rows_obj)
    done: dict[tuple[str, str], MapSlot] = {}
    for item in rows:
        if not isinstance(item, dict):
            continue
        row = cast("dict[str, object]", item)
        task = str(row.get("task") or "")
        arm = str(row.get("arm") or "")
        state = str(row.get("state") or "")
        if state != "done":
            continue
        done[(task, arm)] = MapSlot(
            task=task,
            arm=arm,
            state="done",
            passed=bool(row.get("passed")),
            trace_id=str(row.get("trace_id") or ""),
            first_edit=_edit_step(row.get("first_edit")),
        )
    return done


@beartype
def _edit_step(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        return -1
    return value


@beartype
def _summary(slots: list[MapSlot]) -> dict[str, object]:
    def passed(arm: str) -> int:
        return sum(1 for slot in slots if slot.arm == arm and slot.passed)

    done = [slot for slot in slots if slot.state == "done"]
    by_task: dict[str, dict[str, bool]] = {}
    for slot in done:
        by_task.setdefault(slot.task, {})[slot.arm] = slot.passed
    typed_only = 0
    current_only = 0
    for arms in by_task.values():
        if ARM_CURRENT not in arms or ARM_TYPED not in arms:
            continue
        if arms[ARM_TYPED] and not arms[ARM_CURRENT]:
            typed_only += 1
        if arms[ARM_CURRENT] and not arms[ARM_TYPED]:
            current_only += 1
    total = len({slot.task for slot in slots})
    return {
        "tasks": total,
        "done": len(done),
        "errors": sum(1 for slot in slots if slot.state == "error"),
        "current_pass": passed(ARM_CURRENT),
        "typed_pass": passed(ARM_TYPED),
        "typed_only": typed_only,
        "current_only": current_only,
        "mcnemar_p": retrieval_module.mcnemar_p(typed_only, current_only),
    }


@beartype
def run_batch(
    data: Path | None,
    label: str,
    resume: bool,
    cfg: BenchmarkConfig | None = None,
    names: list[str] | None = None,
    arms: tuple[str, ...] = ARMS,
    prompt_variant: str = runner.PROMPT_DEFAULT,
    pairs: list[tuple[str, str]] | None = None,
) -> dict[str, object]:
    """Гоняет выбранные руки. Уже завершённые слоты при ``resume`` не повторяет.

    Без ``names`` и ``pairs`` это все dev и tune, обе руки. ``pairs`` задаёт
    смешанный список, когда у задач разные руки. Вариант ``plan_first`` —
    тот же режим graph: сначала план, затем обязательная характеризация,
    затем правка и видимая проверка. Контейнер, отсечка ``base_sha`` и
    скрытые тесты после остановки не меняются. Holdout по-прежнему не входит.
    """
    active_cfg = cfg or load_config()
    if active_cfg.experiment_id.strip() == "":
        raise PipelineError("map-run", "BENCH_EXPERIMENT_ID не задан")
    if prompt_variant not in runner.PROMPT_VARIANTS:
        raise PipelineError("map-run", f"вариант промпта {prompt_variant} неизвестен")
    if pairs is not None:
        slots = [MapSlot(task=normalize_task(task), arm=arm) for task, arm in pairs]
        allowed = set(dev_tune_names(data))
        for slot in slots:
            if slot.task not in allowed:
                raise PipelineError("map-run", f"задача не из dev+tune: {slot.task}")
            if slot.arm not in ARMS:
                raise PipelineError("map-run", f"рука {slot.arm} неизвестна")
    else:
        chosen = dev_tune_names(data) if names is None else names
        if len(chosen) == 0:
            raise PipelineError("map-run", "dev и tune пусты")
        slots = build_slots(chosen, arms)
    if len(slots) == 0:
        raise PipelineError("map-run", "нет слотов")
    target = checkpoint_path(data, label)
    if target.is_file() and not resume:
        raise PipelineError("map-run", "checkpoint уже есть, нужен --resume")
    done = _load_done(target) if resume else {}
    for slot in slots:
        previous = done.get((slot.task, slot.arm))
        if previous is not None:
            slot.state = previous.state
            slot.passed = previous.passed
            slot.trace_id = previous.trace_id
            slot.first_edit = previous.first_edit
    started = datetime.now(UTC).isoformat(timespec="seconds")
    session = smoke_session.open_session(active_cfg, data)
    try:
        for index, slot in enumerate(slots):
            if slot.state == "done":
                continue
            print(
                f"slot {index + 1}/{len(slots)} {slot.task} {slot.arm}",
                flush=True,
            )
            try:
                record = runner.run_one(
                    slot.task,
                    mode="graph",
                    config=active_cfg,
                    data=data,
                    smoke=session,
                    prompt_variant=prompt_variant,
                    include_change_map=slot.arm == ARM_TYPED,
                )
            except Exception as exc:  # noqa: BLE001 — слот не останавливает партию
                slot.state = "error"
                slot.error = f"{type(exc).__name__}: {exc}"[:500]
            else:
                slot.state = "done"
                slot.passed = bool(record.get("pass"))
                slot.trace_id = str(record.get("trace_id") or "")
                slot.first_edit = _edit_step(record.get("first_edit_step"))
            _save(
                target,
                {
                    "experiment_id": active_cfg.experiment_id,
                    "model": active_cfg.model,
                    "prompt_variant": prompt_variant,
                    "started": started,
                    "slots": [slot.__dict__ for slot in slots],
                },
            )
    finally:
        cleanup = smoke_session.close_session(session)
    report: dict[str, object] = {
        "experiment_id": active_cfg.experiment_id,
        "model": active_cfg.model,
        "prompt_variant": prompt_variant,
        "label": label,
        "summary": _summary(slots),
        "cleanup": cleanup,
        "checkpoint": str(target),
        "slots": [slot.__dict__ for slot in slots],
    }
    report_path = paths.reports_dir(data) / f"map-{label}.json"
    _save(report_path, report)
    report["report"] = str(report_path)
    return report
