-- §13 ТЗ. Выполнять каждый SELECT в указанной СУБД.

-- 1 PostgreSQL
-- Помесячное число движений и количество товара по типам, месяцы в UTC.
SELECT
    date_trunc('month', movement_at AT TIME ZONE 'UTC')::date AS month,
    movement_type,
    count(*) AS movement_count,
    sum(quantity) AS total_quantity
FROM public.stock_movements
GROUP BY month, movement_type
ORDER BY month, movement_type COLLATE "C";

-- 1 ClickHouse
SELECT
    toStartOfMonth(toDate(movement_at, 'UTC')) AS month,
    movement_type,
    count() AS movement_count,
    sum(quantity) AS total_quantity
FROM warehouse_dwh.fact_stock_movement
GROUP BY month, movement_type
ORDER BY month, movement_type;

-- 2 PostgreSQL
-- Топ-10 по числу движений, при равенстве выше товар с меньшим ID.
WITH activity AS (
    SELECT product_id, count(*) AS movement_count
    FROM public.stock_movements
    GROUP BY product_id
)
SELECT p.product_id, p.sku, p.name, a.movement_count
FROM activity AS a
JOIN public.products AS p ON p.product_id = a.product_id
ORDER BY a.movement_count DESC, p.product_id
LIMIT 10;

-- 2 ClickHouse
WITH activity AS (
    SELECT product_id, count() AS movement_count
    FROM warehouse_dwh.fact_stock_movement
    GROUP BY product_id
)
SELECT p.product_id, p.sku, p.name, a.movement_count
FROM activity AS a
JOIN (SELECT product_id, sku, name FROM warehouse_dwh.dim_product FINAL) AS p
    ON p.product_id = a.product_id
ORDER BY a.movement_count DESC, p.product_id
LIMIT 10;

-- 3 PostgreSQL
-- Статистика по всем поставщикам, включая поставщиков без поступлений.
WITH receipts_by_supplier AS (
    SELECT
        r.supplier_id,
        count(DISTINCT r.document_no) AS receipt_count,
        sum(i.quantity) AS total_quantity,
        sum(i.quantity * i.unit_cost) AS purchase_amount
    FROM public.receipts AS r
    JOIN public.receipt_items AS i ON i.receipt_id = r.receipt_id
    GROUP BY r.supplier_id
)
SELECT
    s.supplier_id,
    s.supplier_code,
    s.name,
    coalesce(r.receipt_count, 0) AS receipt_count,
    coalesce(r.total_quantity, 0::numeric) AS total_quantity,
    coalesce(r.purchase_amount, 0::numeric) AS purchase_amount
FROM public.suppliers AS s
LEFT JOIN receipts_by_supplier AS r ON s.supplier_id = r.supplier_id
ORDER BY purchase_amount DESC, s.supplier_id;

-- 3 ClickHouse
WITH receipts_by_supplier AS (
    SELECT
        supplier_id,
        uniqExact(document_no) AS receipt_count,
        sum(quantity) AS total_quantity,
        sum(toDecimal128(quantity, 3) * toDecimal128(unit_amount, 2)) AS purchase_amount
    FROM warehouse_dwh.fact_stock_movement
    WHERE movement_type = 'receipt' AND supplier_id IS NOT NULL
    GROUP BY supplier_id
)
SELECT
    s.supplier_id,
    s.supplier_code,
    s.name,
    ifNull(r.receipt_count, 0) AS receipt_count,
    ifNull(r.total_quantity, toDecimal128(0, 3)) AS total_quantity,
    ifNull(r.purchase_amount, toDecimal128(0, 5)) AS purchase_amount
FROM (SELECT supplier_id, supplier_code, name FROM warehouse_dwh.dim_supplier FINAL) AS s
LEFT JOIN receipts_by_supplier AS r ON s.supplier_id = r.supplier_id
ORDER BY purchase_amount DESC, s.supplier_id;
