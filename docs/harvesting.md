# Сбор задач

Сборщик читает `repos.toml` и пишет карточки в `data/tasks`. Экземпляр принимается, если тесты из задачи падают до эталона и проходят после него.

## Закреплённый проход

```bash
uv run python -m db_pipeline --core postgres
```

PostgreSQL берёт следующий образец из `samples/postgres`. После трёх отказов оракула среди этих закреплённых кандидатов поиск останавливается. Отказы обхода истории в этот счётчик не входят. DuckDB берёт PR из конфига, SQLite — закреплённый sha.

## Обход истории

```bash
uv run python -m db_pipeline --core postgres --harvest --scan 40 --accept 1 --oracle-budget 3
```

Окно идёт по первой родительской линии от новых коммитов к старым. Курсор лежит в `data/cursors/<ядро>.json`. Коммит PostgreSQL без изменённого `expected/*.out` не собирается. После оракула каталог `data/work/<sha>` удаляется.

Для графа и последующего `convert`/`run` клон PostgreSQL должен быть полным. Конфиг `clone_depth = 1` относится к первичному частичному клону сборщика и для графа недостаточен.

## Оракул

Образ содержит только инструменты сборки. Исходники `base_sha` монтируются снаружи. Логи пишутся в `data/oracle/<sha>/before.log` и `after.log`.

## Проверка

Принятая карточка конвертируется:

```bash
uv run python -m db_pipeline.benchmark convert
uv run python -m db_pipeline.benchmark validate
```

В публичном JSON нет diff, `gold_patch` и `test_patch`.
