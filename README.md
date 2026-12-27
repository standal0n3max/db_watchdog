# db_watchdog

Стенд собирает задачи по коммитам ядра СУБД и прогоняет агента OpenCode на PostgreSQL в одноразовом контейнере: режим `bare` без графа и режим `graph` с MCP-сервером git-native графа.

## Задача и ограничения

Нужно проверить, помогает ли граф истории и символов ядра агенту чинить реальный баг PostgreSQL. Агент видит постановку и имена скрытых тестов. Эталонный патч, содержимое тестов и коммит `head_sha` ему не показывают. История в контейнере оборвана на `base_sha`.

Оценка идёт на 299 задачах PostgreSQL: 5 dev, 15 tune, 279 holdout. DuckDB и SQLite собираются тем же сборщиком, в holdout не входят. Один прогон — одна попытка, температура 0, лимит 80 шагов. Holdout не переигрывается.

Стенд не обещает прирост качества от графа: на holdout разница рук статистически не подтверждена. Сравнение с внешними системами в этот срез не входит.

Числа ниже получены на теге `holdout-frozen-r1` (коммит `0f8a056`) и графе `d6f3e631…`. Текущий код сохраняет хэши конфигов OpenCode, план holdout и 279 bare-промптов. Граф после этого тега пересобирался: актуальный индекс не обязан совпадать с файлом holdout.

## Минимальный пример

После установки и заполнения `.env`:

```bash
uv run python -m db_pipeline.benchmark doctor --no-probe
```

Успешный ответ содержит `"ok": true` и перечисляет Docker, образ задачи и ключи Langfuse. Пример фрагмента:

```json
{"ok": true, "docker": true, "image": true, "langfuse": true}
```

Полный `probe` дополнительно проверяет шлюз модели, отказ 403 для чужой модели, восемь инструментов графа и отказ по `head_sha`.

## Установка

Нужны Python 3.11, [uv](https://docs.astral.sh/uv/), Docker и Git.

```bash
git clone https://github.com/standal0n3max/db_watchdog.git
cd db_watchdog
uv sync --locked
cp .env.example .env
```

В `.env` задайте `OPENROUTER_API_KEY` и ключи Langfuse. По умолчанию источник модели — `openrouter`, модель — `deepseek/deepseek-v4-flash`. Стек трасс поднимается так:

```bash
cp docker/langfuse/.env.example docker/langfuse/.env
make langfuse-up
```

Проверка без Docker-тестов:

```bash
uv run python -m pytest tests -q
uv run mypy
uv run pyright
```

## Цепочка на своей задаче

Графу и прогону нужен полный клон PostgreSQL, не `--depth 1` и не `--filter=blob:none`:

```bash
git clone https://git.postgresql.org/git/postgresql.git data/clones/postgres
uv run python -m db_pipeline --core postgres --harvest --scan 40 --accept 1 --oracle-budget 3
uv run python -m db_pipeline.benchmark convert
uv run python -m db_pipeline.benchmark validate
uv run python -m db_pipeline.benchmark build
BENCH_EXPERIMENT_ID=local-check uv run python -m db_pipeline.benchmark run <sha12> --mode bare
```

Сбор останавливается после оракула: тест должен упасть до эталона и пройти после. В журнале будет `"oracle_status": "accepted"`. `convert` печатает `"written": 1` и `"failures": []`. `validate` печатает `"ok": true`. Публичный JSON содержит только `func`, `area`, `goal`, `contract`, `graded_by`.

`run` печатает запись с `verdict` `PASS` или `FAIL`, пустым `mounts`, `integration.ok`, `record_finalized` и `cleanup.ok`. Код возврата 1 при `FAIL` — ответ модели, не поломка стенда. Для режима `graph` дополнительно проверяются `briefing.delivered` и `cutoff.ok`. `validate` и `run` меняют индекс общего клона, параллельно их не запускайте.

Если за окно `--scan 40` ни одна задача не принята, это ещё не поломка: запустите следующее окно.

Готовые публичные задачи можно взять из GitHub Release. Эталоны туда не кладутся, поэтому чужую задачу только из Release прогнать нельзя: для `run` нужны локальные oracle и полный клон.

Повтор прогона с другим вариантом промпта:

```bash
uv run python -m db_pipeline.benchmark map-run --arm current --prompt-variant plan_first
```

## Результаты holdout

Первичная метрика — ITT pass@1 на 279 задачах, один повтор, партия `holdout-frozen-r1-2026-11-14`.

| Рука | Прогоны | pass@1 |
|---|---:|---:|
| bare | 279 | 169 |
| graph | 279 | 176 |

Парный McNemar посчитан по 244 полным парам, где обе руки пригодны: p = 0,60. Значимой разницы нет. Остальные 47 прогонов из 558 не вошли в пары из-за лимита шагов, обрыва, компакции, таймаута или сбоя. Формула p-value в README — точный двусторонний биномиальный тест из `eval`.

Сверка сохранённых записей, если они лежат в `data/runs`:

```bash
uv run python -m db_pipeline.benchmark eval --section holdout --experiment-id holdout-frozen-r1-2026-11-14
```

## Воспроизведение

```bash
uv run python -m db_pipeline.benchmark graph-build
uv run python -m db_pipeline.benchmark graph-split
uv run python -m db_pipeline.benchmark pairwise --section frozen --repeats 1 --prompt-variant directive
uv run python -m db_pipeline.benchmark eval --section holdout --experiment-id holdout-frozen-r1-2026-11-14
uv run python -m db_pipeline.benchmark map-run --arm both
```

`graph-split --freeze` не нужен: holdout уже записан в `constraints/benchmark-holdout.txt`. Команды `pairwise`, `eval` и `map-run` описаны в `docs/protocol.md`.

Режимы прогона: `bare` и `graph`. Варианты промпта graph-руки: `directive`, `situational`, `no_commit`, `plan_first`. Holdout шёл с `directive`.

Полезные проверки графа:

```bash
uv run python -m db_pipeline.benchmark graph-coverage
uv run python -m db_pipeline.benchmark graph-canary
uv run python -m db_pipeline.benchmark probe
```

Интеграция graph-руки требует доставленную сводку и отсечку. Отсутствие вызовов MCP самим агентом больше не считается ошибкой интеграции.

## Секреты

`.env` и `docker/langfuse/.env` в git не попадают. Ключ модели живёт только в model-gateway. Task-контейнер ключ OpenRouter не получает. `data/`, граф, oracle и сырые трассы локальные.

## Структура

```text
src/db_pipeline/                 сборщик: harvest, оракул, журнал
src/db_pipeline/benchmark/       convert, runner, pairwise, eval, map-run
src/db_pipeline/benchmark/graph/ граф, MCP-сервер, отсечка base_sha
samples/postgres/                три закреплённых образца PostgreSQL
dags/core_pipelines.py           DAG duckdb_pipeline, postgres_pipeline, sqlite_pipeline
docker/                          образы сборки, задачи, графа, gateway, Langfuse
docs/                            архитектура, harvest, протокол, граф, релиз
constraints/                     holdout и пререгистрация эксперимента
tests/                           pytest без data/, .env и соседних репозиториев
```

Подробности сборщика — в [docs/harvesting.md](docs/harvesting.md). Устройство стенда — в [docs/architecture.md](docs/architecture.md).

Документация: [docs/architecture.md](docs/architecture.md), [docs/harvesting.md](docs/harvesting.md), [docs/protocol.md](docs/protocol.md), [docs/graph-cutoff.md](docs/graph-cutoff.md), [docs/isolation.md](docs/isolation.md), [docs/langfuse.md](docs/langfuse.md), [docs/smoke.md](docs/smoke.md), [docs/provenance.md](docs/provenance.md), [docs/release.md](docs/release.md).

CI на GitHub Actions гоняет `uv sync --locked`, `pytest`, `mypy` и `pyright` без Docker и без `data/`.

## Лицензия

MIT. Текст в файле [LICENSE](LICENSE). Образцы в `samples/postgres/` взяты из pg-gym, автор Dmitry Gilemkhanov, лицензия MIT.
