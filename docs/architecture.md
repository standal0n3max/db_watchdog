# Архитектура

Пакет делится на сборщик и стенд оценки. Сборщик готовит карточки задач. Стенд конвертирует карточку в публичную задачу и приватный oracle, затем гоняет агента.

```text
harvest / закреплённый проход
        → оракул
        → data/tasks
        → convert / validate
        → runner (контейнер, агент, вердикт)
        → eval / pairwise
граф graph.sqlite → MCP → runner
model-gateway → runner
```

## Сборщик

`python -m db_pipeline` и DAG в `dags/core_pipelines.py` вызывают одни стадии: watch, fetch, filter, compile, verify, запись. Обход истории — `harvest.py`. Закреплённый проход и `--harvest` заканчиваются после оракула.

Три ядра: DuckDB, PostgreSQL, SQLite. У каждого свой образ инструментов. Оценка агента сейчас идёт только по PostgreSQL.

## Стенд

`convert` строит публичный JSON (`func`, `area`, `goal`, `contract`, `graded_by`) и oracle. `runner.py` поднимает одноразовый контейнер без bind mounts, прячет тесты, обрывает историю, запускает OpenCode, возвращает тесты и считает вердикт. Тексты промпта живут в `prompting.py`, публикация трассы — в `trace.py`.

Режим `graph` поднимает контейнер MCP. Сервер читает `graph.sqlite` через `GraphView` с отсечкой `base_sha`. Ключ модели остаётся в model-gateway.

## Данные

`data/` в git не входит: клон ядра, журнал, задачи, oracle, прогоны, граф. Публичный слой задач можно выгрузить командой `release`. Граф пересобирается из полного клона PostgreSQL.
