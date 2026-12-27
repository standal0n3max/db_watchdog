# pyright: reportUnknownVariableType=false
"""Закреплённые DAG трёх ядер: расписание выключено.

Один файл объявляет ``duckdb_pipeline``, ``postgres_pipeline`` и ``sqlite_pipeline``.
Стадии — одни и те же функции пакета, граф передаёт id ядра. Обход истории
этим DAG не запускается: он идёт командой ``--harvest``.

``cast`` не меняет значение. Airflow подставляет XCom, а проверка типов видит
словарь ``StageResult``.
"""
from __future__ import annotations

from typing import cast

import pendulum
from airflow.decorators import dag, task

from db_pipeline.stages import (
    StageResult,
    compile_stage,
    fetch_change,
    filter_stage,
    verify_stage,
    watch_repos,
    write_record,
)


def _build_pipeline(core_id: str) -> None:
    @task
    def watchRepos() -> StageResult:
        if core_id == "duckdb":
            return watch_repos()
        return watch_repos(core_id=core_id)

    @task
    def fetchChange(payload: StageResult) -> StageResult:
        return fetch_change(payload)

    @task
    def filterCandidate(payload: StageResult) -> StageResult:
        return filter_stage(payload)

    @task
    def compileTask(payload: StageResult) -> StageResult:
        return compile_stage(payload)

    @task
    def verifyEnvironment(payload: StageResult) -> StageResult:
        return verify_stage(payload)

    @task
    def writeRecord(payload: StageResult) -> StageResult:
        return write_record(payload)

    watched = cast(StageResult, watchRepos())
    fetched = cast(StageResult, fetchChange(watched))
    filtered = cast(StageResult, filterCandidate(fetched))
    compiled = cast(StageResult, compileTask(filtered))
    verified = cast(StageResult, verifyEnvironment(compiled))
    writeRecord(verified)


@dag(
    dag_id="duckdb_pipeline",
    schedule=None,
    start_date=pendulum.datetime(2026, 10, 10, tz="UTC"),
    catchup=False,
    tags=["duckdb"],
)
def duckdb_pipeline() -> None:
    """Закреплённый проход DuckDB по PR из repos.toml. Обход истории — команда --harvest."""
    _build_pipeline("duckdb")


@dag(
    dag_id="postgres_pipeline",
    schedule=None,
    start_date=pendulum.datetime(2026, 10, 10, tz="UTC"),
    catchup=False,
    tags=["postgres"],
)
def postgres_pipeline() -> None:
    """Закреплённый проход PostgreSQL по образцу из samples/postgres. Обход истории — команда --harvest."""
    _build_pipeline("postgres")


@dag(
    dag_id="sqlite_pipeline",
    schedule=None,
    start_date=pendulum.datetime(2026, 10, 10, tz="UTC"),
    catchup=False,
    tags=["sqlite"],
)
def sqlite_pipeline() -> None:
    """Закреплённый проход SQLite по sha из repos.toml. Обход истории — команда --harvest."""
    _build_pipeline("sqlite")


duckdb_pipeline()
postgres_pipeline()
sqlite_pipeline()
