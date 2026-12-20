# Аналитическая система «Склад»

Учебный проект складской аналитики. Генератор создает операции в PostgreSQL, ETL проверяет данные и загружает ClickHouse. В хранилище есть две витрины и десять аналитических запросов.

## Структура репозитория

| Путь | Назначение |
| --- | --- |
| [`src/`](src/) | Подключения к СУБД, складские операции, генератор и ETL |
| [`sql/`](sql/) | Схемы PostgreSQL и ClickHouse, staging, витрины, аналитика и запросы для замеров |
| [`docs/`](docs/) | ТЗ, модели данных, архитектура, результаты замеров и итоговый отчёт |

## Окружение

Нужны Python 3.12, PostgreSQL и ClickHouse с доступным HTTP-портом. SQL можно выполнять в DBeaver. [Версии проверенного стенда](docs/benchmark_results.md#окружение-и-данные).

В PowerShell из корня проекта создайте окружение, установите [зависимости](requirements.txt) и скопируйте шаблон настроек.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Заполните параметры `PG_*` и `CH_*` в локальном `.env` по [шаблону](.env.example). Для PostgreSQL нужен заполненный пароль. Пароль ClickHouse может быть пустым, если это разрешено на сервере.

## Развёртывание баз

Шаги ниже рассчитаны на пустой стенд.

1. Запустите PostgreSQL. В DBeaver на административном подключении создайте пустую базу `warehouse_oltp`. Подключитесь к ней и выполните [схему OLTP](sql/01_oltp_schema.sql).
2. Запустите ClickHouse и подключитесь к нему в DBeaver. Выполните [схему DWH](sql/03_clickhouse_schema.sql), которая создаёт `warehouse_dwh`, затем [DDL служебного слоя](sql/04_staging.sql) и [DDL витрин](sql/05_data_marts.sql).

## Генерация и загрузка

Создайте справочники и 500 000 движений, затем загрузите ClickHouse.

```powershell
.\.venv\Scripts\python.exe -m src.generate --mode reference --seed 42
.\.venv\Scripts\python.exe -m src.generate --mode initial --seed 42 --movements 500000
.\.venv\Scripts\python.exe -m src.etl --mode initial
```

Для воспроизведения испытания запустите инкрементальную порцию с `seed=43` на состоянии сразу после Initial Load. Для проверки генератора с откатом используйте `--dry-run` в режимах `initial` и `incremental`.

```powershell
.\.venv\Scripts\python.exe -m src.generate --mode incremental --seed 43 --movements 1000
.\.venv\Scripts\python.exe -m src.etl --mode incremental
```

## Аналитические запросы

В DBeaver на подключении ClickHouse откройте [sql/06_analytics.sql](sql/06_analytics.sql), выделите нужный `SELECT` и нажмите `Ctrl+Enter`. В запросе №6 задаётся SKU, в №8 — SKU и код склада. Для воспроизведения замеров используйте [инструкцию исследования производительности](docs/benchmark_results.md#воспроизведение).

## Сценарий защиты

1. После Initial Load покажите число движений в обеих базах и последний подтвержденный watermark.
2. Загрузите новую порцию с `seed=44`. Покажите прирост `stock_movements`, порцию в `stg_extract` и `success` в `etl_runs`.

   ```powershell
   .\.venv\Scripts\python.exe -m src.generate --mode incremental --seed 44 --movements 1000
   .\.venv\Scripts\python.exe -m src.etl --mode incremental
   ```

3. Покажите [карантин](#демонстрация-карантина), обновленные факты и остатки. Выполните один аналитический запрос.
4. Повторите Incremental Load без запуска генератора. Покажите `rows_loaded=0` и совпадение общего числа фактов с числом уникальных `movement_id`. [Контрольные запросы](docs/report.md#контрольные-запросы).

### Демонстрация карантина

После завершения ETL запустите в PowerShell пробу с семью тестовыми строками. Она показывает все шесть групп ошибок §9 ТЗ, пишет только в служебные таблицы и сохраняет прежний watermark.

```powershell
.\.venv\Scripts\python.exe -m src.etl --mode quarantine-demo
```

Успешная демонстрация выводит `status=failed`, `rows_read=7`, `rows_loaded=0` и `rows_rejected=7`.

| Тестовая ошибка | Код | Строк |
|---|---|---:|
| Категория без названия | `MISSING_VALUE` | 1 |
| Нулевое количество перемещения | `INVALID_AMOUNT` | 1 |
| Некорректная дата движения | `INVALID_DATE` | 1 |
| Движение с неподтвержденной ссылкой на товар | `BROKEN_REFERENCE` | 1 |
| Две категории с одним кодом | `DUPLICATE` | 2 |
| Перемещение внутри одного склада | `IMPOSSIBLE_OPERATION` | 1 |

Подставьте выведенный `batch_id` вместо `BATCH_UUID` в запросах для ClickHouse.

```sql
SELECT source_name, error_code, error_message
FROM warehouse_dwh.etl_quarantine
WHERE batch_id = toUUID('BATCH_UUID');

SELECT status, rows_read, rows_loaded, rows_rejected
FROM warehouse_dwh.etl_runs FINAL
WHERE batch_id = toUUID('BATCH_UUID');
```

## Документация

- [Техническое задание](docs/etap2.pdf)
- [Логическая модель OLTP](docs/data_model.md)
- [Архитектура ClickHouse, ETL и витрин](docs/architecture.md)
- [Исследование производительности](docs/benchmark_results.md)
- [Итоговый отчёт по §16](docs/report.md)
