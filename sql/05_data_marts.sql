-- §11 ТЗ. Дневной оборот по складам и товарам.
CREATE VIEW warehouse_dwh.mart_daily_turnover AS
WITH warehouse_movements AS (
    SELECT
        toDate(movement_at, 'UTC') AS day,
        assumeNotNull(leg.1) AS warehouse_id,
        product_id,
        movement_type,
        leg.2 AS direction,
        quantity,
        toDecimal128(quantity, 3) * toDecimal128(ifNull(unit_amount, 0), 2) AS amount
    FROM warehouse_dwh.fact_stock_movement
    -- Перемещение создаёт исходящую операцию на одном складе и входящую на другом.
    ARRAY JOIN [
        (source_warehouse_id, 'out'),
        (destination_warehouse_id, 'in')
    ] AS leg
    WHERE leg.1 IS NOT NULL
),
daily AS (
    SELECT
        day,
        warehouse_id,
        product_id,
        sumIf(quantity, movement_type = 'receipt' AND direction = 'in') AS receipt_quantity,
        sumIf(quantity, movement_type = 'shipment' AND direction = 'out') AS shipment_quantity,
        sumIf(quantity, movement_type = 'transfer' AND direction = 'in') AS transfer_in_quantity,
        sumIf(quantity, movement_type = 'transfer' AND direction = 'out') AS transfer_out_quantity,
        sumIf(amount, movement_type = 'receipt' AND direction = 'in') AS receipt_amount,
        sumIf(amount, movement_type = 'shipment' AND direction = 'out') AS shipment_amount,
        count() AS operation_count
    FROM warehouse_movements
    GROUP BY day, warehouse_id, product_id
)
SELECT
    day,
    warehouse_id,
    product_id,
    receipt_quantity,
    shipment_quantity,
    transfer_in_quantity,
    transfer_out_quantity,
    receipt_amount,
    shipment_amount,
    receipt_amount + shipment_amount AS turnover_amount,
    -- Знаменатель безопасен даже при вычислении обеих ветвей if.
    if(receipt_quantity = 0, NULL,
       divideDecimal(receipt_amount, if(receipt_quantity = 0, toDecimal128(1, 3), receipt_quantity), 6)) AS avg_unit_cost,
    if(shipment_quantity = 0, NULL,
       divideDecimal(shipment_amount, if(shipment_quantity = 0, toDecimal128(1, 3), shipment_quantity), 6)) AS avg_unit_price,
    operation_count
FROM daily;

-- §11 ТЗ. Ежедневные складские остатки.
CREATE VIEW warehouse_dwh.mart_daily_stock AS
WITH
    (SELECT toDate(max(movement_at), 'UTC') FROM warehouse_dwh.fact_stock_movement) AS last_day,
    pair_start AS (
        SELECT warehouse_id, product_id, min(day) AS first_day
        FROM warehouse_dwh.mart_daily_turnover
        GROUP BY warehouse_id, product_id
    ),
    calendar AS (
        SELECT
            addDays(first_day, arrayJoin(range(toUInt64(dateDiff('day', first_day, last_day) + 1)))) AS day,
            warehouse_id,
            product_id
        FROM pair_start
    ),
    daily_flows AS (
        SELECT
            c.day AS day,
            c.warehouse_id AS warehouse_id,
            c.product_id AS product_id,
            ifNull(t.receipt_quantity, toDecimal128(0, 3)) AS receipt_quantity,
            ifNull(t.shipment_quantity, toDecimal128(0, 3)) AS shipment_quantity,
            ifNull(t.transfer_in_quantity, toDecimal128(0, 3)) AS transfer_in_quantity,
            ifNull(t.transfer_out_quantity, toDecimal128(0, 3)) AS transfer_out_quantity
        FROM calendar AS c
        LEFT JOIN warehouse_dwh.mart_daily_turnover AS t USING (day, warehouse_id, product_id)
    ),
    daily_changes AS (
        SELECT *,
            receipt_quantity + transfer_in_quantity - shipment_quantity - transfer_out_quantity AS net_change
        FROM daily_flows
    ),
    balances AS (
        SELECT *,
            sum(net_change) OVER (
                PARTITION BY warehouse_id, product_id
                ORDER BY day
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS closing_balance
        FROM daily_changes
    )
SELECT
    day,
    warehouse_id,
    product_id,
    receipt_quantity,
    shipment_quantity,
    transfer_in_quantity,
    transfer_out_quantity,
    net_change,
    closing_balance - net_change AS opening_balance,
    closing_balance
FROM balances;
