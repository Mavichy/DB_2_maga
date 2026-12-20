-- 1. Топ-10 товаров по числу движений. Перемещение считается одним фактом.
WITH activity AS (
    SELECT product_id, count() AS movement_count
    FROM warehouse_dwh.fact_stock_movement
    GROUP BY product_id
)
SELECT
    p.sku,
    p.name AS product_name,
    a.movement_count,
    dense_rank() OVER (ORDER BY a.movement_count DESC) AS activity_rank
FROM activity AS a
INNER JOIN (SELECT product_id, sku, name FROM warehouse_dwh.dim_product FINAL) AS p USING (product_id)
ORDER BY activity_rank, p.sku
LIMIT 10;

-- 2. Топ-10 товаров с наименьшим денежным оборотом, включая нулевой.
WITH turnover AS (
    SELECT product_id, sum(turnover_amount) AS amount
    FROM warehouse_dwh.mart_daily_turnover
    GROUP BY product_id
)
SELECT
    p.sku,
    p.name AS product_name,
    ifNull(t.amount, toDecimal128(0, 5)) AS turnover_amount
FROM (SELECT product_id, sku, name FROM warehouse_dwh.dim_product FINAL) AS p
LEFT JOIN turnover AS t USING (product_id)
ORDER BY turnover_amount, p.sku
LIMIT 10;

-- 3. Месячные поступления и отгрузки и их абсолютное изменение к предыдущему месяцу.
WITH monthly AS (
    SELECT
        toStartOfMonth(day) AS month,
        sum(receipt_quantity) AS received,
        sum(shipment_quantity) AS shipped
    FROM warehouse_dwh.mart_daily_turnover
    GROUP BY month
    ORDER BY month WITH FILL STEP INTERVAL 1 MONTH
)
SELECT
    month,
    received,
    shipped,
    received - lag(toNullable(received)) OVER (ORDER BY month) AS received_change,
    shipped - lag(toNullable(shipped)) OVER (ORDER BY month) AS shipped_change
FROM monthly
ORDER BY month;

-- 4. Сезонность отгрузок по месяцам года за два полных календарных года.
WITH seasonal AS (
    SELECT
        toMonth(day) AS month_number,
        sumIf(shipment_quantity, toYear(day) = 2024) AS shipped_2024,
        sumIf(shipment_quantity, toYear(day) = 2025) AS shipped_2025
    FROM warehouse_dwh.mart_daily_turnover
    WHERE day >= '2024-01-01' AND day < '2026-01-01'
    GROUP BY month_number
    ORDER BY month_number WITH FILL FROM 1 TO 13 STEP 1
)
SELECT
    month_number,
    shipped_2024,
    shipped_2025,
    divideDecimal(shipped_2024 + shipped_2025, toDecimal128(2, 0), 4) AS avg_shipped
FROM seasonal
ORDER BY month_number;

-- 5. Среднее количество товара в одном движении каждого типа.
SELECT
    movement_type,
    count() AS movement_count,
    sum(quantity) AS total_quantity,
    divideDecimal(total_quantity, toDecimal128(movement_count, 0), 6) AS avg_quantity
FROM warehouse_dwh.fact_stock_movement
GROUP BY movement_type
ORDER BY movement_type;

-- 6. Средневзвешенная закупочная цена выбранного SKU и её изменение с предыдущего месяца с закупками.
WITH
    'SKU-0001' AS selected_sku,
    monthly AS (
        SELECT
            toStartOfMonth(t.day) AS month,
            sum(t.receipt_quantity) AS received,
            sum(t.receipt_amount) AS receipt_amount,
            divideDecimal(receipt_amount, received, 6) AS weighted_unit_cost
        FROM warehouse_dwh.mart_daily_turnover AS t
        INNER JOIN (SELECT product_id, sku FROM warehouse_dwh.dim_product FINAL) AS p USING (product_id)
        WHERE p.sku = selected_sku AND t.receipt_quantity > 0
        GROUP BY month
    )
SELECT
    selected_sku AS sku,
    month,
    received,
    receipt_amount,
    weighted_unit_cost,
    weighted_unit_cost - lag(toNullable(weighted_unit_cost)) OVER (ORDER BY month) AS unit_cost_change
FROM monthly
ORDER BY month;

-- 7. Сколько документов поступления, товара и закупочной стоимости приходится на поставщика.
WITH receipts AS (
    SELECT
        supplier_id,
        uniqExact(document_no) AS receipt_count,
        sum(quantity) AS received,
        sum(toDecimal128(quantity, 3) * toDecimal128(unit_amount, 2)) AS receipt_amount
    FROM warehouse_dwh.fact_stock_movement
    WHERE movement_type = 'receipt' AND supplier_id IS NOT NULL
    GROUP BY supplier_id
)
SELECT
    s.supplier_code,
    s.name AS supplier_name,
    ifNull(r.receipt_count, 0) AS receipt_count,
    ifNull(r.received, toDecimal128(0, 3)) AS received,
    ifNull(r.receipt_amount, toDecimal128(0, 5)) AS receipt_amount
FROM (SELECT supplier_id, supplier_code, name FROM warehouse_dwh.dim_supplier FINAL) AS s
LEFT JOIN receipts AS r USING (supplier_id)
ORDER BY receipt_amount DESC, s.supplier_code;

-- 8. Дневная история остатков выбранного SKU на складе с отметкой последнего дня.
WITH
    'SKU-0001' AS selected_sku,
    'WH-001' AS selected_warehouse
SELECT
    s.day,
    p.sku,
    w.warehouse_code,
    s.opening_balance,
    s.net_change,
    s.closing_balance,
    s.day = max(s.day) OVER () AS is_latest_day
FROM warehouse_dwh.mart_daily_stock AS s
INNER JOIN (SELECT product_id, sku FROM warehouse_dwh.dim_product FINAL) AS p USING (product_id)
INNER JOIN (SELECT warehouse_id, warehouse_code FROM warehouse_dwh.dim_warehouse FINAL) AS w USING (warehouse_id)
WHERE p.sku = selected_sku AND w.warehouse_code = selected_warehouse
ORDER BY s.day;

-- 9. Условная оценка дефицита по складам при запасе менее чем на семь дней.
-- Среднее считается за 30 календарных дней, включая последний день данных и дни без отгрузок.
WITH
    (SELECT toDate(max(movement_at), 'UTC') FROM warehouse_dwh.fact_stock_movement) AS last_data_day,
    recent AS (
        SELECT
            warehouse_id,
            product_id,
            argMax(closing_balance, day) AS latest_stock,
            sum(shipment_quantity) AS shipped_30d
        FROM warehouse_dwh.mart_daily_stock
        WHERE day BETWEEN subtractDays(last_data_day, 29) AND last_data_day
        GROUP BY warehouse_id, product_id
    )
SELECT
    last_data_day AS as_of_day,
    w.warehouse_code,
    p.sku,
    r.latest_stock AS latest_stock,
    r.shipped_30d AS shipped_30d,
    divideDecimal(r.shipped_30d, toDecimal128(30, 0), 6) AS avg_daily_shipped,
    divideDecimal(
        r.latest_stock * 30,
        if(r.shipped_30d = 0, toDecimal128(1, 3), r.shipped_30d),
        6
    ) AS days_of_stock
FROM recent AS r
INNER JOIN (SELECT product_id, sku FROM warehouse_dwh.dim_product FINAL) AS p USING (product_id)
INNER JOIN (SELECT warehouse_id, warehouse_code FROM warehouse_dwh.dim_warehouse FINAL) AS w USING (warehouse_id)
WHERE r.shipped_30d > 0 AND r.latest_stock * 30 < r.shipped_30d * 7
ORDER BY days_of_stock, w.warehouse_code, p.sku;

-- 10. Сравнение годовых количеств, стоимости поступлений и отгрузок и оборота.
SELECT
    toYear(day) AS year,
    sum(receipt_quantity) AS received,
    sum(shipment_quantity) AS shipped,
    sum(receipt_amount) AS receipt_amount,
    sum(shipment_amount) AS shipment_amount,
    sum(turnover_amount) AS turnover_amount
FROM warehouse_dwh.mart_daily_turnover
WHERE day >= '2024-01-01' AND day < '2026-01-01'
GROUP BY year
ORDER BY year;
