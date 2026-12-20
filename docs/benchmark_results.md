# Исследование производительности PostgreSQL и ClickHouse

Сравнение выполнено по [§13 ТЗ](etap2.pdf). Три пары запросов находятся в [sql/07_benchmark.sql](../sql/07_benchmark.sql).

## Окружение и данные

| Параметр | Значение |
| --- | --- |
| Компьютер | Intel Core i7-11370H, 4 ядра, 8 потоков, около 16 ГиБ ОЗУ |
| PostgreSQL | 18.6 в Windows 11 |
| ClickHouse | 26.11.1.123 в Ubuntu под WSL 2 |
| Клиент | Python 3.12.10, `psycopg` 3.3.10, `clickhouse-connect` 1.14.0 |
| Данные | По 501 000 движений с 01.01.2024 по 30.01.2026 UTC в каждой СУБД |

## Методика

1. Открыли по одному подключению к каждой СУБД. Запросы выполняли только на чтение.
2. Для каждой пары сделали по одному прогреву и точно сравнили результаты. Совпали 75 строк помесячной статистики, 10 строк топа и 20 строк по поставщикам. Количества и суммы сравнивали через `Decimal`, месяцы считали в UTC.
3. Сделали по пять замеров для каждого запроса. Первую СУБД чередовали, начиная с ClickHouse. После каждого прогона сверяли результат с прогревом.
4. `time.perf_counter()` измерял время от отправки запроса до получения всех строк в Python. Подключение и сверка результатов в замер не входили.
5. В ClickHouse отключили кеш результатов через `use_query_cache=0`, в `psycopg` отключили подготовку запросов через `prepare=False`. Кеши ОС и СУБД не очищали.

## Фактические замеры

Все времена указаны в миллисекундах. Прогрев исключен из расчета статистики.

| Запрос | СУБД | Прогрев | 1 | 2 | 3 | 4 | 5 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1. Движения по месяцам и типам | PostgreSQL | 272,675 | 217,176 | 207,485 | 234,505 | 191,039 | 193,749 |
| 1. Движения по месяцам и типам | ClickHouse | 83,047 | 40,323 | 42,607 | 42,994 | 42,903 | 53,352 |
| 2. Топ-10 товаров | PostgreSQL | 170,091 | 66,607 | 159,142 | 180,594 | 167,095 | 70,415 |
| 2. Топ-10 товаров | ClickHouse | 33,299 | 35,576 | 85,734 | 38,237 | 81,717 | 78,556 |
| 3. Статистика поставщиков | PostgreSQL | 642,425 | 1 025,087 | 1 047,152 | 914,546 | 865,129 | 995,540 |
| 3. Статистика поставщиков | ClickHouse | 137,467 | 151,761 | 82,531 | 74,772 | 76,036 | 69,999 |

## Сравнение

| Запрос | PostgreSQL, мин. / мед. / макс. (мс) | ClickHouse, мин. / мед. / макс. (мс) | Медиана PG / CH |
| --- | ---: | ---: | ---: |
| 1. Движения по месяцам и типам | 191,039 / 207,485 / 234,505 | 40,323 / 42,903 / 53,352 | 4,836× |
| 2. Топ-10 товаров | 66,607 / 159,142 / 180,594 | 35,576 / 78,556 / 85,734 | 2,026× |
| 3. Статистика поставщиков | 865,129 / 995,540 / 1 047,152 | 69,999 / 76,036 / 151,761 | 13,093× |

- **Движения по месяцам.** PostgreSQL запланировал параллельное последовательное сканирование и сортировку для группировки. ClickHouse читает три нужных столбца факта и агрегирует их перед итоговой сортировкой.
- **Топ-10 товаров.** PostgreSQL использует параллельное сканирование индекса по `product_id`, а ClickHouse для подсчета читает один столбец факта. Здесь разница медиан самая небольшая. В пятом раунде PostgreSQL выполнил запрос быстрее - 70,415 против 78,556 мс.
- **Поставщики.** Здесь разница медиан самая большая. В PostgreSQL план включает соединение заголовков и позиций поступлений и сортировку для подсчета уникальных документов. В ClickHouse поставщик, номер документа, количество и цена уже находятся в факте. Справочник присоединяется после агрегации.

Планы проверены обычным `EXPLAIN` вне серии замеров.

## Ограничения сравнения

PostgreSQL и ClickHouse работают в разных средах. У них разные модели хранения, индексы и способы подключения. Замеры отражают работу трех запросов на этом стенде и объеме данных.

## Воспроизведение

Выполните блок в PowerShell из корня проекта. Он запускает шесть `SELECT` и выводит результаты замеров в терминал.

```powershell
@'
from contextlib import closing
from decimal import Decimal
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter
import platform
import re

from src.db import get_ch_client, get_pg_connection

sql = Path("sql/07_benchmark.sql").read_text(encoding="utf-8-sig")
parts = re.split(r"(?m)^-- ([1-3]) (PostgreSQL|ClickHouse)\s*$", sql)
queries = {(int(n), db): s.strip().removesuffix(";")
           for n, db, s in zip(parts[1::3], parts[2::3], parts[3::3])}
pg_name, ch_name = "PostgreSQL", "ClickHouse"
assert len(parts) == 19 and len(queries) == 6 and sql.count(";") == 6
ch_settings = {"readonly": 1, "use_query_cache": 0}
with get_pg_connection() as pg, closing(get_ch_client()) as ch:
    pg.read_only = True
    assert pg.execute("SHOW transaction_read_only").fetchone()[0] == "on"
    assert ch.query("SELECT getSetting('readonly'), getSetting('use_query_cache')",
                    settings=ch_settings).result_rows[0] == (1, 0)
    print("Python", platform.python_version(), "psycopg", version("psycopg"),
          "clickhouse-connect", version("clickhouse-connect"))
    print("PostgreSQL", pg.execute("SELECT version()").fetchone()[0])
    print("ClickHouse", ch.query("SELECT version()", settings=ch_settings).result_rows[0][0])
    pg_data = pg.execute("""
        SELECT count(*), min((movement_at AT TIME ZONE 'UTC')::date),
               max((movement_at AT TIME ZONE 'UTC')::date)
        FROM public.stock_movements
    """).fetchone()
    ch_data = ch.query("""
        SELECT count(), min(toDate(movement_at, 'UTC')), max(toDate(movement_at, 'UTC'))
        FROM warehouse_dwh.fact_stock_movement
    """, settings=ch_settings).result_rows[0]
    assert pg_data == ch_data and pg_data[0] == 501_000, (pg_data, ch_data)
    print("Data", *pg_data)

    def run(pair, db):
        statement = queries[pair, db]
        start = perf_counter()
        if db == pg_name:
            rows = pg.execute(statement, prepare=False).fetchall()
        else:
            rows = ch.query(statement, settings=ch_settings).result_rows
        return rows, (perf_counter() - start) * 1000

    expected = {}
    for pair in range(1, 4):
        row_pg, warm_pg = run(pair, pg_name)
        row_ch, warm_ch = run(pair, ch_name)
        assert row_pg == row_ch, f"Results differ in pair {pair}"
        decimal_columns = {1: (3,), 2: (), 3: (4, 5)}[pair]
        assert all(isinstance(row[i], Decimal) for rows in (row_pg, row_ch)
                   for row in rows for i in decimal_columns)
        expected[pair] = row_pg
        print(f"Pair {pair} rows={len(row_pg)} warmup PG={warm_pg:.3f} CH={warm_ch:.3f} ms")

    for pair in range(1, 4):
        samples = {pg_name: [], ch_name: []}
        for attempt in range(5):
            order = (ch_name, pg_name) if attempt % 2 == 0 else (pg_name, ch_name)
            for db in order:
                rows, ms = run(pair, db)
                assert rows == expected[pair], (pair, db, attempt)
                samples[db].append(ms)
        for db, times in samples.items():
            runs = " ".join(f"{ms:.3f}" for ms in times)
            print(f"{pair} {db} ms: {runs} | {min(times):.3f} {median(times):.3f} {max(times):.3f}")
        print(f"{pair} PG/CH {median(samples[pg_name]) / median(samples[ch_name]):.3f}")
'@ | .\.venv\Scripts\python.exe -B -
```
