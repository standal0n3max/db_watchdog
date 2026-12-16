"""Три повтора directive и plan_first на тех же 20 задачах dev+tune.

Голый OpenCode не запускается: его 17/20 остаётся однократной контрольной
точкой. Шесть партий не продолжают ночные checkpoint 8 декабря. Внутри
повтора нечётная задача начинает с directive, чётная — с plan_first.
Следующий повтор стартует, когда оба режима дошли до 20. Обрыв продолжает
свой checkpoint. В конце r3 отчёт пишется по записям map-*.json.
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

from beartype import beartype

from db_pipeline.benchmark import map_batch, paths, runner
from db_pipeline.benchmark import session as smoke_session
from db_pipeline.benchmark.config import BenchmarkConfig, load_config
from db_pipeline.benchmark.graph.briefing import mentioned_paths
from db_pipeline.benchmark.map_batch import MapSlot
from db_pipeline.environment import load_environment
from db_pipeline.errors import PipelineError

REPEATS = (1, 2, 3)
MODES = ("directive", "plan_first")
EXPECTED_TASKS = 20
NIGHT_SCORE = {"bare": "17/20", "directive": "15/20", "plan_first": "13/20"}
REPORT_NAME = "graph-anchor-2026-12-17.json"


@beartype
def party_label(mode: str, repeat: int) -> str:
    return f"graph-anchor-2026-12-17-{mode}-r{repeat}"


@beartype
def mode_order(index: int) -> tuple[str, str]:
    """Нечётная задача (1, 3, 5, …) начинает с directive."""
    if (index + 1) % 2 == 1:
        return ("directive", "plan_first")
    return ("plan_first", "directive")


@beartype
def require_openrouter(cfg: BenchmarkConfig) -> None:
    """Повтор идёт через OpenRouter и DeepInfra, как ночной прогон."""
    if cfg.model_source != "openrouter":
        raise PipelineError("anchor", f"источник {cfg.model_source}, нужен openrouter")
    if cfg.model != "deepseek/deepseek-v4-flash":
        raise PipelineError("anchor", f"модель {cfg.model}")
    if cfg.openrouter_provider != "deepinfra":
        raise PipelineError("anchor", f"провайдер {cfg.openrouter_provider}")
    if not cfg.openrouter_key_present:
        raise PipelineError("anchor", "OPENROUTER_API_KEY не задан")


@beartype
def variant_of(mode: str) -> str:
    if mode == "directive":
        return runner.PROMPT_DIRECTIVE
    if mode == "plan_first":
        return runner.PROMPT_PLAN_FIRST
    raise PipelineError("anchor", f"режим {mode} неизвестен")


@beartype
def fresh_slots(names: list[str]) -> list[MapSlot]:
    return [MapSlot(task=name, arm=map_batch.ARM_CURRENT) for name in names]


@beartype
def load_slots(target: Path, names: list[str]) -> tuple[list[MapSlot], str]:
    slots = fresh_slots(names)
    if not target.is_file():
        return slots, ""
    mapping = _as_dict(json.loads(target.read_text(encoding="utf-8")))
    if mapping is None:
        raise PipelineError("anchor", "checkpoint повреждён")
    started = str(mapping.get("started") or "")
    raw = _as_list(mapping.get("slots"))
    if raw is None:
        raise PipelineError("anchor", "в checkpoint нет слотов")
    done: dict[str, dict[str, object]] = {}
    for item in raw:
        row = _as_dict(item)
        if row is None or str(row.get("state") or "") != "done":
            continue
        done[str(row.get("task") or "")] = row
    for slot in slots:
        previous = done.get(slot.task)
        if previous is None:
            continue
        slot.state = "done"
        slot.passed = bool(previous.get("passed"))
        slot.trace_id = str(previous.get("trace_id") or "")
        slot.first_edit = _edit_step(previous.get("first_edit"))
    return slots, started


@beartype
def save_slots(
    target: Path,
    label: str,
    cfg: BenchmarkConfig,
    variant: str,
    started: str,
    slots: list[MapSlot],
) -> None:
    payload = {
        "experiment_id": label,
        "model": cfg.model,
        "prompt_variant": variant,
        "started": started,
        "slots": [slot.__dict__ for slot in slots],
    }
    paths.write_atomic(target, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")


@beartype
def write_map(
    data: Path | None,
    label: str,
    cfg: BenchmarkConfig,
    variant: str,
    slots: list[MapSlot],
) -> Path:
    passed = sum(1 for slot in slots if slot.state == "done" and slot.passed)
    report = {
        "experiment_id": label,
        "model": cfg.model,
        "prompt_variant": variant,
        "label": label,
        "summary": {
            "tasks": len(slots),
            "done": sum(1 for slot in slots if slot.state == "done"),
            "errors": sum(1 for slot in slots if slot.state == "error"),
            "passed": passed,
            "score": f"{passed}/{len(slots)}",
        },
        "slots": [slot.__dict__ for slot in slots],
    }
    target = paths.reports_dir(data) / f"map-{label}.json"
    paths.write_atomic(target, json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    return target


@beartype
def run_repeat(
    repeat: int,
    names: list[str],
    data: Path | None,
    session: smoke_session.SmokeSession,
) -> None:
    boards: dict[str, list[MapSlot]] = {}
    configs: dict[str, BenchmarkConfig] = {}
    started: dict[str, str] = {}
    for mode in MODES:
        label = party_label(mode, repeat)
        cfg = replace(load_config(), experiment_id=label)
        target = map_batch.checkpoint_path(data, label)
        slots, stored_started = load_slots(target, names)
        boards[mode] = slots
        configs[mode] = cfg
        started[mode] = stored_started
    for index, name in enumerate(names):
        for mode in mode_order(index):
            slots = boards[mode]
            slot = slots[index]
            if slot.task != name:
                raise PipelineError("anchor", f"слот {slot.task} не совпал с {name}")
            label = party_label(mode, repeat)
            target = map_batch.checkpoint_path(data, label)
            if slot.state == "done":
                print(f"r{repeat} {mode} {index + 1}/{len(names)} {name} skip", flush=True)
                continue
            if started[mode] == "":
                started[mode] = datetime.now(UTC).isoformat(timespec="seconds")
            print(f"r{repeat} {mode} {index + 1}/{len(names)} {name}", flush=True)
            cfg = configs[mode]
            try:
                record = runner.run_one(
                    name,
                    mode="graph",
                    config=cfg,
                    data=data,
                    smoke=session,
                    prompt_variant=variant_of(mode),
                    include_change_map=False,
                )
            except Exception as exc:  # noqa: BLE001 — слот не останавливает повтор
                slot.state = "error"
                slot.error = f"{type(exc).__name__}: {exc}"[:500]
                print(f"r{repeat} {mode} error {name}: {slot.error}", flush=True)
            else:
                slot.state = "done"
                slot.passed = bool(record.get("pass"))
                slot.trace_id = str(record.get("trace_id") or "")
                slot.first_edit = _edit_step(record.get("first_edit_step"))
                print(
                    f"r{repeat} {mode} done {name} verdict={record.get('verdict')}",
                    flush=True,
                )
            save_slots(target, label, cfg, variant_of(mode), started[mode], slots)
    for mode in MODES:
        label = party_label(mode, repeat)
        target = write_map(data, label, configs[mode], variant_of(mode), boards[mode])
        print(f"r{repeat} {mode} report {target}", flush=True)


@beartype
def main() -> None:
    load_environment()
    require_openrouter(load_config())
    names = map_batch.dev_tune_names(None)
    if len(names) != EXPECTED_TASKS:
        raise PipelineError("anchor", f"dev+tune это {len(names)} задач, ждали {EXPECTED_TASKS}")
    print(f"tasks {len(names)} repeats {len(REPEATS)}", flush=True)
    for repeat in REPEATS:
        print(f"repeat r{repeat}", flush=True)
        session = smoke_session.open_session(load_config(), None)
        try:
            run_repeat(repeat, names, None, session)
        finally:
            cleanup = smoke_session.close_session(session)
            print(f"r{repeat} cleanup {cleanup.get('ok')}", flush=True)
    report_path = write_final(None)
    print(f"anchor report {report_path}", flush=True)


@beartype
def write_final(data: Path | None) -> Path:
    """Сводит шесть map-*.json: вердикты, согласие трёх повторов и первую строку."""
    names = map_batch.dev_tune_names(data)
    maps = _maps(data)
    scores: dict[str, dict[str, str]] = {}
    agreement: dict[str, dict[str, object]] = {}
    stable: dict[str, dict[str, object]] = {}
    tasks: list[dict[str, object]] = []
    for mode in MODES:
        scores[mode] = {
            f"r{repeat}": _score(maps[mode][repeat]) for repeat in REPEATS
        }
        matched = 0
        file_stable = 0
        for name in names:
            runs = [_one_run(data, maps[mode][repeat], name, repeat) for repeat in REPEATS]
            if _verdicts_match(runs):
                matched += 1
            if _briefing_matches(runs):
                file_stable += 1
            _store_runs(tasks, name, mode, runs)
        agreement[mode] = {
            "tasks": len(names),
            "three_verdicts_match": matched,
            "fraction": round(matched / len(names), 4) if len(names) else 0.0,
        }
        stable[mode] = {"tasks": len(names), "file_and_symbol_match": file_stable}
    payload = {
        "night": NIGHT_SCORE,
        "scores": scores,
        "agreement": agreement,
        "briefing_stable": stable,
        "tasks": tasks,
    }
    target = paths.reports_dir(data) / REPORT_NAME
    paths.write_atomic(target, json.dumps(payload, ensure_ascii=False, indent=2) + "\n")
    return target


@beartype
def _maps(data: Path | None) -> dict[str, dict[int, dict[str, object]]]:
    found: dict[str, dict[int, dict[str, object]]] = {}
    for mode in MODES:
        found[mode] = {}
        for repeat in REPEATS:
            path = paths.reports_dir(data) / f"map-{party_label(mode, repeat)}.json"
            found[mode][repeat] = _load_map(path)
    return found


@beartype
def _score(report: dict[str, object]) -> str:
    summary = _as_dict(report.get("summary"))
    if summary is None:
        return ""
    return str(summary.get("score") or "")


@beartype
def _one_run(
    data: Path | None, report: dict[str, object], task: str, repeat: int
) -> dict[str, object]:
    slot = _slot(report, task)
    record = _run_record(data, task, str(slot.get("trace_id") or ""))
    briefing = _briefing_text(record)
    files = mentioned_paths(briefing)
    return {
        "repeat": repeat,
        "verdict": _verdict(slot),
        "briefing_file": files[0] if len(files) > 0 else "",
        "briefing_symbol": _first_symbol(briefing),
        "agent_file": _agent_file(record),
    }


@beartype
def _store_runs(
    tasks: list[dict[str, object]], task: str, mode: str, runs: list[dict[str, object]]
) -> None:
    for entry in tasks:
        if entry.get("task") == task:
            entry[mode] = runs
            return
    tasks.append({"task": task, mode: runs})


@beartype
def _verdicts_match(runs: list[dict[str, object]]) -> bool:
    verdicts = [str(item.get("verdict") or "") for item in runs]
    if len(verdicts) != 3:
        return False
    if verdicts[0] not in {"PASS", "FAIL"}:
        return False
    return verdicts[0] == verdicts[1] == verdicts[2]


@beartype
def _briefing_matches(runs: list[dict[str, object]]) -> bool:
    files = [str(item.get("briefing_file") or "") for item in runs]
    symbols = [str(item.get("briefing_symbol") or "") for item in runs]
    if len(files) != 3 or files[0] == "":
        return False
    return files[0] == files[1] == files[2] and symbols[0] == symbols[1] == symbols[2]


@beartype
def _as_dict(value: object) -> dict[str, object] | None:
    if not isinstance(value, dict):
        return None
    raw = cast("dict[object, object]", value)
    return {str(key): item for key, item in raw.items()}


@beartype
def _as_list(value: object) -> list[object] | None:
    if not isinstance(value, list):
        return None
    return cast("list[object]", value)


@beartype
def _edit_step(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        return -1
    return value


@beartype
def _load_map(path: Path) -> dict[str, object]:
    if not path.is_file():
        raise PipelineError("anchor", f"нет отчёта {path.name}")
    mapping = _as_dict(json.loads(path.read_text(encoding="utf-8")))
    if mapping is None:
        raise PipelineError("anchor", f"отчёт {path.name} повреждён")
    return mapping


@beartype
def _slot(report: dict[str, object], task: str) -> dict[str, object]:
    raw = _as_list(report.get("slots"))
    if raw is None:
        return {}
    for item in raw:
        row = _as_dict(item)
        if row is not None and str(row.get("task") or "") == task:
            return row
    return {}


@beartype
def _verdict(slot: dict[str, object]) -> str:
    if str(slot.get("state") or "") == "error":
        return "ERROR"
    if str(slot.get("state") or "") != "done":
        return "MISSING"
    return "PASS" if bool(slot.get("passed")) else "FAIL"


@beartype
def _run_record(data: Path | None, task: str, trace_id: str) -> dict[str, object]:
    if trace_id == "":
        return {}
    target = paths.runs_dir(data) / f"{task}__graph__{trace_id}.json"
    if not target.is_file():
        return {}
    mapping = _as_dict(json.loads(target.read_text(encoding="utf-8")))
    if mapping is None:
        return {}
    return mapping


@beartype
def _briefing_text(record: dict[str, object]) -> str:
    briefing = _as_dict(record.get("briefing"))
    if briefing is None:
        return ""
    return str(briefing.get("text") or "")


@beartype
def _first_symbol(text: str) -> str:
    lines = text.splitlines()
    if "symbols" not in lines:
        return ""
    for line in lines[lines.index("symbols") + 1 :]:
        if not line.startswith("- "):
            break
        if line == "- none" or line.endswith(": not_found"):
            continue
        return line[2:].split(" ", 1)[0]
    return ""


@beartype
def _agent_file(record: dict[str, object]) -> str:
    raw = _as_list(record.get("tool_events"))
    if raw is None:
        return ""
    for item in raw:
        event = _as_dict(item)
        if event is None or str(event.get("tool") or "") != "read":
            continue
        try:
            loaded = _as_dict(json.loads(str(event.get("input") or "")))
        except json.JSONDecodeError:
            continue
        if loaded is None:
            continue
        path = str(loaded.get("filePath") or "")
        marker = "/postgres/"
        if marker in path:
            path = path.split(marker, 1)[1]
        if path != "":
            return path
    return ""


if __name__ == "__main__":
    main()
