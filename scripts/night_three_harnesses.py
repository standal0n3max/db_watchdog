"""Ночной прогон трёх обвязок на всех dev и tune.

Одна обвязка за раз, одни и те же 20 задач. Holdout не запускается.
Повторный запуск пропускает уже законченное: у голого OpenCode свой
checkpoint, у двух графовых стадий — ``--resume`` их ``map-run``.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from pathlib import Path

from beartype import beartype

from db_pipeline.benchmark import map_batch, paths, runner
from db_pipeline.benchmark import session as smoke_session
from db_pipeline.benchmark.config import BenchmarkConfig, load_config
from db_pipeline.environment import load_environment
from db_pipeline.errors import PipelineError

BARE_EXPERIMENT = "night-2026-12-08-bare"
DIRECTIVE_EXPERIMENT = "night-2026-12-08-directive"
PLAN_FIRST_EXPERIMENT = "night-2026-12-08-plan-first"
BARE_LABEL = "bare-devtune"
DIRECTIVE_LABEL = "directive-devtune"
PLAN_FIRST_LABEL = "plan-first-devtune"
EXPECTED_TASKS = 20


@dataclass
class BareMark:
    """Законченный прогон голого OpenCode. Повтор его не трогает."""

    task: str
    passed: bool
    trace_id: str


@beartype
def bare_checkpoint(data: Path | None) -> Path:
    return paths.reports_dir(data) / f"{BARE_LABEL}.checkpoint.json"


@beartype
def load_bare(path: Path) -> list[BareMark]:
    if not path.is_file():
        return []
    loaded: object = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise PipelineError("night", "checkpoint голого OpenCode повреждён")
    raw = loaded.get("finished")
    if not isinstance(raw, list):
        raise PipelineError("night", "в checkpoint голого OpenCode нет списка")
    marks: list[BareMark] = []
    for item in raw:
        if not isinstance(item, dict):
            raise PipelineError("night", "запись checkpoint голого OpenCode повреждена")
        marks.append(
            BareMark(
                task=str(item.get("task") or ""),
                passed=bool(item.get("passed")),
                trace_id=str(item.get("trace_id") or ""),
            )
        )
    return marks


@beartype
def save_bare(path: Path, marks: list[BareMark]) -> None:
    payload = {
        "experiment_id": BARE_EXPERIMENT,
        "finished": [
            {"task": mark.task, "passed": mark.passed, "trace_id": mark.trace_id}
            for mark in marks
        ],
    }
    paths.write_atomic(path, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")


@beartype
def require_openrouter(cfg: BenchmarkConfig) -> None:
    """Ночь идёт через OpenRouter. Чужой источник останавливает скрипт до задач."""
    if cfg.model_source != "openrouter":
        raise PipelineError("night", f"источник {cfg.model_source}, нужен openrouter")
    if cfg.model != "deepseek/deepseek-v4-flash":
        raise PipelineError("night", f"модель {cfg.model}")
    if cfg.openrouter_provider != "deepinfra":
        raise PipelineError("night", f"провайдер {cfg.openrouter_provider}")
    if not cfg.openrouter_key_present:
        raise PipelineError("night", "OPENROUTER_API_KEY не задан")


@beartype
def run_bare(names: list[str], data: Path | None) -> None:
    """Голый OpenCode по всем 20. Граф не поднимается, шлюз один на стадию."""
    cfg = replace(load_config(), experiment_id=BARE_EXPERIMENT)
    target = bare_checkpoint(data)
    marks = load_bare(target)
    done = {mark.task for mark in marks}
    print(f"stage bare {len(done)}/{len(names)} already finished", flush=True)
    session = smoke_session.open_session(cfg, data)
    try:
        for index, name in enumerate(names):
            if name in done:
                print(f"bare {index + 1}/{len(names)} {name} skip", flush=True)
                continue
            print(f"bare {index + 1}/{len(names)} {name}", flush=True)
            try:
                record = runner.run_one(
                    name,
                    mode="bare",
                    config=cfg,
                    data=data,
                    smoke=session,
                    prompt_variant=runner.PROMPT_DIRECTIVE,
                )
            except Exception as exc:  # noqa: BLE001 — слот не останавливает ночь
                print(f"bare error {name}: {type(exc).__name__}: {exc}", flush=True)
                continue
            marks.append(
                BareMark(
                    task=name,
                    passed=bool(record.get("pass")),
                    trace_id=str(record.get("trace_id") or ""),
                )
            )
            save_bare(target, marks)
            print(
                f"bare done {name} verdict={record.get('verdict')} "
                f"provider={record.get('openrouter_provider')}",
                flush=True,
            )
    finally:
        cleanup = smoke_session.close_session(session)
        print(f"bare cleanup {cleanup.get('ok')}", flush=True)


@beartype
def run_graph(names: list[str], data: Path | None, label: str, variant: str, experiment: str) -> None:
    """Одна рука ``current`` на всех 20. Существующий checkpoint продолжается."""
    cfg = replace(load_config(), experiment_id=experiment)
    resume = map_batch.checkpoint_path(data, label).is_file()
    print(f"stage {label} variant={variant} resume={resume}", flush=True)
    report = map_batch.run_batch(
        data,
        label,
        resume,
        cfg=cfg,
        names=names,
        arms=(map_batch.ARM_CURRENT,),
        prompt_variant=variant,
    )
    summary = report.get("summary")
    print(f"stage {label} summary {json.dumps(summary, ensure_ascii=False)}", flush=True)


@beartype
def main() -> None:
    load_environment()
    require_openrouter(load_config())
    names = map_batch.dev_tune_names(None)
    if len(names) != EXPECTED_TASKS:
        raise PipelineError("night", f"dev+tune это {len(names)} задач, ждали {EXPECTED_TASKS}")
    print(f"tasks {len(names)}", flush=True)
    run_bare(names, None)
    run_graph(names, None, DIRECTIVE_LABEL, runner.PROMPT_DIRECTIVE, DIRECTIVE_EXPERIMENT)
    run_graph(names, None, PLAN_FIRST_LABEL, runner.PROMPT_PLAN_FIRST, PLAN_FIRST_EXPERIMENT)
    print("night finished", flush=True)


if __name__ == "__main__":
    main()
