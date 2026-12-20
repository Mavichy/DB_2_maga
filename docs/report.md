# Итоговый отчет по проекту «Склад»

## Цель и архитектура

Цель проекта - связать генерацию складских операций, их загрузку в ClickHouse и аналитику по [ТЗ](etap2.pdf).

- **OLTP.** Документ, движения и обновление остатков записываются в одной транзакции. Текущие остатки позволяют проверить запас без пересчета истории. [Модель](data_model.md), [DDL](../sql/01_oltp_schema.sql), [операции](../src/operations.py), [генератор](../src/generate.py).
- **DWH.** Один факт на движение и три измерения. SCD Type 1 сохраняет актуальные атрибуты справочников, а сортировка факта по времени поддерживает отбор по периоду. [Архитектура](architecture.md), [DDL](../sql/03_clickhouse_schema.sql).
- **ETL.** Пакеты по 5 000 строк ограничивают расход памяти. Карантин хранит отклоненные строки. Подтвержденные границы и проверка ключей перед вставкой позволяют повторить загрузку. [Код ETL](../src/etl.py), [служебные таблицы](../sql/04_staging.sql).
- **Аналитика.** Две витрины из DWH рассчитывают оборот и остатки на день UTC по складу и товару. [Витрины](../sql/05_data_marts.sql), [запросы](../sql/06_analytics.sql), [запуск проекта](../README.md).

## Испытания по разделу 14

Испытание №6 проведено в отдельной базе на том же сервере ClickHouse. Остальные результаты получены на рабочем стенде. [Команды запуска](../README.md#генерация-и-загрузка), [контрольные запросы](#контрольные-запросы).

| № | Сценарий | Как проверяли | Фактический результат |
| --- | --- | --- | --- |
| 1 | Первичная генерация и Initial Load | Генерация с `seed=42`, затем проверка журнала ETL и числа фактов. | 500 000 движений за 2024-2025 годы. Прочитано 500 533 строки, вставлено 500 523, отклонено 0. Статус `success`, watermark 531008. |
| 2 | Повтор ETL без изменений | Повтор Initial и Incremental до новой порции. | Initial прочитал 500 533 строки, Incremental прочитал 533 справочные строки. Оба завершились с `success`, 0 вставок и 0 отклонений. |
| 3 | Новая порция и Incremental Load | Генерация с `seed=43`, затем сверка прироста и watermark после ETL. | Добавлено 1 000 движений. Прочитано 1 543 строки, вставлено 1 020, отклонено 0. Статус `success`, watermark вырос с 531008 до 533008. |
| 4 | Изменение существующих данных | Сверка SKU и названий в PostgreSQL и `dim_product FINAL`. | 10 новых и 10 переименованных товаров. Актуальные атрибуты всех 510 товаров совпали. |
| 5 | Карантин | Пробные строки в staging, сверка `etl_quarantine` и `etl_runs` по `batch_id`. | Два запуска с `failed`. В каждом прочитано и отклонено 8 строк, вставлено 0, покрыты все шесть групп проверок. |
| 6 | Восстановление после частичного сбоя | Сбой после первого пакета перед следующим, затем повтор с теми же данными. | При `failed` записано 2 факта, watermark остался 101. Повтор пропустил эти 2 факта, вставил еще 2 и завершился с `success` и watermark 105. Итог - 5 фактов и 5 уникальных ID. |
| 7 | Отсутствие дублей | Повтор Incremental без изменений и подсчет уникальных ID. | Прочитано 543 справочные строки, вставлено 0. В ClickHouse 501 000 фактов и 501 000 уникальных ID. |
| 8 | Сверка OLTP, DWH и витрин | Сравнение количеств, денежных сумм, измерений и остатков. | Расхождений нет. [Результаты сверки](#сверка-oltp-dwh-и-витрин). |

### Контрольные запросы

Выполните запросы на соответствующем подключении. Строки последней загруженной порции доступны в staging до очистки по TTL.

**PostgreSQL**

```sql
SELECT count(*) AS movements, count(DISTINCT movement_id) AS unique_movements
FROM public.stock_movements;

SELECT movement_type, count(*) AS movements, sum(quantity) AS quantity
FROM public.stock_movements
GROUP BY movement_type
ORDER BY movement_type COLLATE "C";

SELECT
    (SELECT sum(quantity * unit_cost) FROM public.receipt_items) AS receipt_amount,
    (SELECT sum(quantity * unit_price) FROM public.shipment_items) AS shipment_amount;

SELECT warehouse_id, product_id, quantity
FROM public.stock_balances
ORDER BY warehouse_id, product_id;

SELECT p.product_id, p.sku, p.name, c.category_code, c.name AS category_name
FROM public.products AS p
JOIN public.categories AS c USING (category_id)
ORDER BY p.product_id;
```

**ClickHouse**

```sql
SELECT count() AS movements, uniqExact(movement_id) AS unique_movements
FROM warehouse_dwh.fact_stock_movement;

SELECT movement_type, count() AS movements, sum(quantity) AS movement_quantity,
       sum(toDecimal128(quantity, 3) * toDecimal128(unit_amount, 2)) AS amount
FROM warehouse_dwh.fact_stock_movement
GROUP BY movement_type
ORDER BY movement_type;

SELECT mode, status, rows_read, rows_loaded, rows_rejected,
       movement_id_from, movement_id_to
FROM warehouse_dwh.etl_runs FINAL
ORDER BY started_at DESC, batch_id DESC;

SELECT movement_id_to
FROM warehouse_dwh.etl_runs FINAL
WHERE status = 'success' AND finished_at IS NOT NULL
ORDER BY finished_at DESC, started_at DESC, batch_id DESC
LIMIT 1;

SELECT source_name, count() AS rows_in_staging
FROM warehouse_dwh.stg_extract
WHERE batch_id = (
    SELECT batch_id
    FROM warehouse_dwh.etl_runs FINAL
    WHERE mode = 'incremental' AND status = 'success' AND rows_loaded > 0
    ORDER BY finished_at DESC, started_at DESC, batch_id DESC
    LIMIT 1
)
GROUP BY source_name
ORDER BY source_name;

SELECT batch_id, error_code, count() AS rejected
FROM warehouse_dwh.etl_quarantine
GROUP BY batch_id, error_code
ORDER BY batch_id, error_code;

SELECT product_id, sku, name, category_code, category_name
FROM warehouse_dwh.dim_product FINAL
ORDER BY product_id;

SELECT sum(receipt_quantity), sum(shipment_quantity),
       sum(transfer_in_quantity), sum(transfer_out_quantity),
       sum(receipt_amount), sum(shipment_amount), sum(turnover_amount)
FROM warehouse_dwh.mart_daily_turnover;

SELECT warehouse_id, product_id, sum(delta) AS quantity
FROM (
    SELECT destination_warehouse_id AS warehouse_id, product_id, quantity AS delta
    FROM warehouse_dwh.fact_stock_movement
    WHERE destination_warehouse_id IS NOT NULL
    UNION ALL
    SELECT source_warehouse_id AS warehouse_id, product_id, -quantity AS delta
    FROM warehouse_dwh.fact_stock_movement
    WHERE source_warehouse_id IS NOT NULL
)
GROUP BY warehouse_id, product_id
ORDER BY warehouse_id, product_id;

SELECT warehouse_id, product_id, argMax(closing_balance, day) AS quantity
FROM warehouse_dwh.mart_daily_stock
GROUP BY warehouse_id, product_id
ORDER BY warehouse_id, product_id;
```

**Журнал изолированного восстановления в ClickHouse**

Замените `RECOVERY_DB` на имя отдельной базы ClickHouse, в которой проводилось испытание частичного сбоя.

```sql
SELECT mode, status, rows_read, rows_loaded, movement_id_from, movement_id_to
FROM RECOVERY_DB.etl_runs FINAL
ORDER BY started_at;

SELECT count() AS movements, uniqExact(movement_id) AS unique_movements
FROM RECOVERY_DB.fact_stock_movement;
```

## Сверка OLTP, DWH и витрин

В PostgreSQL и ClickHouse по 501 000 движений и столько же уникальных идентификаторов. Число движений по типам сравнивалось по журналу PostgreSQL и таблице фактов ClickHouse. Количества и суммы сравнивались точно, с использованием `Decimal`.

| Тип | Движения в OLTP / DWH | Количество в OLTP / DWH | Количество в витрине оборота |
| --- | ---: | ---: | ---: |
| Поступление | 200 821 / 200 821 | 4 015 629 / 4 015 629 | 4 015 629 |
| Отгрузка | 225 203 / 225 203 | 2 851 940 / 2 851 940 | 2 851 940 |
| Перемещение | 74 976 / 74 976 | 950 523 / 950 523 | 950 523 входящих и 950 523 исходящих |

Закупочная стоимость поступлений составила 29 517 444 367,88, стоимость отгрузок - 26 165 871 934,00, суммарный денежный оборот - 55 683 316 301,88. Суммы совпали в обеих базах и в витрине. Внутренние перемещения денежного оборота не создают.

На последний день данных, 30.01.2026 UTC, для 1 518 пар «склад - товар» сравнили `stock_balances`, сумму приходных и расходных дельт фактов и конечный остаток `mart_daily_stock`. Во всех трех расчетах суммарный остаток равен 1 163 689,000, расхождений по парам 0. В витрине остатков проверено 1 136 393 дневных строки. Дублей по зерну и отрицательных остатков нет. Во всех 688 446 строках за дни без движений остаток перенесен с предыдущего дня. Актуальные атрибуты измерений ClickHouse через `FINAL` совпали с OLTP для 510 товаров, 20 поставщиков и 3 складов.

## Результаты аналитики (§12 ТЗ)

Все десять [запросов](../sql/06_analytics.sql) выполнены в ClickHouse в режиме чтения и сверены с расчетами по фактам. Четыре из них используют оконные функции.

| № | Задача | Результат |
| --- | --- | --- |
| 1 | Наиболее активные товары | 10 строк. Лидер SKU-0296, 1 088 движений. |
| 2 | Минимальный денежный оборот | 10 строк. Минимум на рабочем наборе - 69 135,00. Включение товара с нулевым оборотом проверено тестовой строкой внутри SELECT. |
| 3 | Помесячная динамика | 25 месяцев. Для первого месяца изменение равно NULL. Заполнение пропущенного месяца нулями проверено отдельно. |
| 4 | Сезонность отгрузок | 12 месяцев. В январе 2024 года отгружено 89 630 единиц, в январе 2025 года - 122 936. |
| 5 | Средний объем движения | Поступление - 19,996061, отгрузка - 12,663863, перемещение - 12,677696 единицы. |
| 6 | Динамика средневзвешенной закупочной цены | Для SKU-0001 получено 25 месяцев. На январь 2026 года цена - 13 224,253823, изменение к предыдущему доступному месяцу - −611,795543. |
| 7 | Статистика поставщиков | 20 строк. У SUP-011 учтено 1 868 документов поступления. |
| 8 | История остатков | Для SKU-0001 на WH-001 - 760 дней, конечный остаток на 30.01.2026 - 466 единиц. |
| 9 | Потенциальный дефицит | На 30.01.2026 найдены 3 пары «склад - товар» с запасом на 1,54, 5,00 и 6,67 дня. Порог используется как условная оценка. |
| 10 | Сравнение 2024 и 2025 годов | Денежный оборот - 27 266 052 733,48 в 2024 году и 28 306 762 325,62 в 2025 году. |

## Производительность (§13 ТЗ)

На 501 000 движений результаты трех пар совпали. Затем для каждой пары в каждой СУБД выполнили пять замеров.

| Запрос | PostgreSQL, мин. / мед. / макс. (мс) | ClickHouse, мин. / мед. / макс. (мс) | Отношение медиан PG / CH |
| --- | ---: | ---: | ---: |
| Движения по месяцам и типам | 191,039 / 207,485 / 234,505 | 40,323 / 42,903 / 53,352 | 4,836× |
| Топ-10 активных товаров | 66,607 / 159,142 / 180,594 | 35,576 / 78,556 / 85,734 | 2,026× |
| Статистика поставщиков | 865,129 / 995,540 / 1 047,152 | 69,999 / 76,036 / 151,761 | 13,093× |

ClickHouse показал меньшую медиану во всех трех задачах. В пятом запуске топа товаров PostgreSQL был быстрее. [Методика, все замеры и команда воспроизведения](benchmark_results.md).

## Ограничения и вывод

- Генератор и ETL работают последовательно. При Incremental строки справочников на границе повторно читаются, неизменившиеся версии пропускаются. [Правила извлечения](architecture.md#границы-извлечения).
- Проверен сбой перед следующим пакетом. Потеря ответа на отправленный `INSERT` полностью не испытана. На стенде нет `system.query_log`, а повтор требует подтверждения завершения вставки.
- TTL staging составляет 7 дней. Запись и чтение проверены, удаление строк после истечения срока отдельно не наблюдалось.
- Витрины могут показать записанную часть порции до `success` и после отказа.
- Замеры относятся к этому стенду. Различия сред, моделей хранения и подключений описаны в [отчете о производительности](benchmark_results.md#ограничения-сравнения).

Восемь сценариев выполнены. Сверка 501 000 движений, остатков и справочников не показала расхождений. [Сценарий защиты](../README.md#сценарий-защиты).
