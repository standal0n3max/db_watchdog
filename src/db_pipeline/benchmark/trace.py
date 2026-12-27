"""Публикация трассы одного benchmark-прогона в Langfuse.

Промпт обрезается тем же лимитом, что и остальные тексты трассы. Окно
берётся из реальных времён JSONL, а не из момента отправки.
"""

from __future__ import annotations

import json

from beartype import beartype

from db_pipeline.benchmark import opencode, telemetry
from db_pipeline.benchmark.config import BenchmarkConfig


@beartype
def trace_input(prompt: str) -> str:
    """Тот же промпт, что ушёл агенту, обрезанный лимитом отображения Langfuse."""
    return telemetry.clip_text(prompt)


@beartype
def publish_trace(
    cfg: BenchmarkConfig,
    trace_id: str,
    name: str,
    mode: str,
    record: dict[str, object],
    phases: dict[str, dict[str, object]],
    transcript: opencode.AgentTranscript,
    prompt: str,
) -> dict[str, object]:
    start, end = _trace_window(transcript)
    root = telemetry.OtelSpan(
        name=f"{name} · {mode}",
        start_ns=start,
        end_ns=end,
        attributes={
            "langfuse.trace.name": f"{name} · {mode}",
            "langfuse.trace.metadata.experiment_id": cfg.experiment_id,
            "langfuse.trace.metadata.langfuse_project": cfg.langfuse_project,
            "langfuse.observation.input": trace_input(prompt),
            "langfuse.observation.output": json.dumps(
                {"verdict": record.get("verdict"), "pass": record.get("pass")},
                ensure_ascii=False,
            ),
        },
    )
    children: list[telemetry.OtelSpan] = []
    children.append(
        telemetry.OtelSpan(
            name="harness:verdict",
            start_ns=start,
            end_ns=end,
            parent_id=root.span_id,
            attributes={
                "langfuse.observation.metadata.gates": json.dumps(
                    record.get("gates"), ensure_ascii=False
                ),
                "langfuse.observation.output": str(record.get("verdict", "")),
            },
        )
    )
    for key, value in phases.items():
        children.append(
            telemetry.OtelSpan(
                name=f"harness:{key}",
                start_ns=start,
                end_ns=end,
                parent_id=root.span_id,
                attributes={"langfuse.observation.metadata.ok": str(value.get("ok"))},
            )
        )
    for generation in transcript.generations:
        gen_start = telemetry.ms_to_ns(generation.started) if generation.started else start
        gen_end = telemetry.ms_to_ns(generation.ended) if generation.ended else gen_start + 1
        children.append(
            telemetry.OtelSpan(
                name="opencode:generation",
                start_ns=gen_start,
                end_ns=max(gen_end, gen_start + 1),
                parent_id=root.span_id,
                attributes=telemetry.generation_attributes(
                    cfg.model,
                    generation.text,
                    generation.input_tokens,
                    generation.output_tokens,
                    generation.reasoning_tokens,
                    generation.cache_read,
                    generation.cost,
                    generation.compaction,
                ),
            )
        )
    for tool in transcript.tools:
        children.append(
            telemetry.OtelSpan(
                name=f"opencode:tool:{tool.tool}",
                start_ns=telemetry.ms_to_ns(tool.started),
                end_ns=telemetry.ms_to_ns(tool.ended),
                parent_id=root.span_id,
                attributes={
                    "langfuse.observation.type": "tool",
                    "langfuse.observation.input": telemetry.clip_text(tool.input),
                    "langfuse.observation.output": telemetry.clip_text(tool.output),
                    "langfuse.observation.metadata.status": tool.status,
                },
            )
        )
    payload = telemetry.build_otlp(trace_id, root, children)
    published = telemetry.publish(cfg.otel, trace_id, payload)
    published["expected_events"] = 1 + len(children)
    return published


@beartype
def _trace_window(transcript: opencode.AgentTranscript) -> tuple[int, int]:
    """Реальные времена JSONL, а не один момент публикации трассы."""
    stamps: list[int] = []
    for generation in transcript.generations:
        if generation.started > 0:
            stamps.append(generation.started)
        if generation.ended > 0:
            stamps.append(generation.ended)
    for tool in transcript.tools:
        if tool.started > 0:
            stamps.append(tool.started)
        if tool.ended > 0:
            stamps.append(tool.ended)
    if len(stamps) == 0:
        now = telemetry.now_ns()
        return now, now + 1
    start = telemetry.ms_to_ns(min(stamps))
    end = telemetry.ms_to_ns(max(stamps))
    if end <= start:
        end = start + 1
    return start, end
