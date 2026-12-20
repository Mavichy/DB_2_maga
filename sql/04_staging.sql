-- Снимок извлечённых строк. Строки хранятся 7 дней с момента извлечения.
CREATE TABLE warehouse_dwh.stg_extract (
    batch_id UUID,
    source_name LowCardinality(String),
    source_id Nullable(Int64),
    extracted_at DateTime('UTC'),
    source_modified_at Nullable(DateTime64(6, 'UTC')),
    row_no UInt64,
    payload String
)
ENGINE = MergeTree
ORDER BY (batch_id, row_no)
TTL extracted_at + INTERVAL 7 DAY;

-- Отклонённые строки и причины отказа. Хранятся до завершения испытаний.
CREATE TABLE warehouse_dwh.etl_quarantine (
    batch_id UUID,
    source_name LowCardinality(String),
    source_id Nullable(Int64),
    rejected_at DateTime('UTC'),
    error_code String,
    error_message String,
    payload String
)
ENGINE = MergeTree
ORDER BY (batch_id, source_name, rejected_at);

-- На каждый batch_id ETL пишет версию 1 (running) и одну итоговую версию 2.
-- Подтверждённые границы берутся только из последнего успешного запуска.
CREATE TABLE warehouse_dwh.etl_runs (
    batch_id UUID,
    state_version UInt8,
    mode Enum8('initial' = 1, 'incremental' = 2),
    started_at DateTime64(6, 'UTC'),
    finished_at Nullable(DateTime64(6, 'UTC')),
    status Enum8('running' = 1, 'success' = 2, 'failed' = 3),
    rows_read UInt64,
    rows_loaded UInt64,
    rows_rejected UInt64,
    error_message Nullable(String),
    movement_id_from Nullable(Int64),
    movement_id_to Nullable(Int64),
    products_modified_at_from Nullable(DateTime64(6, 'UTC')),
    products_modified_at_to Nullable(DateTime64(6, 'UTC')),
    categories_modified_at_from Nullable(DateTime64(6, 'UTC')),
    categories_modified_at_to Nullable(DateTime64(6, 'UTC')),
    suppliers_modified_at_from Nullable(DateTime64(6, 'UTC')),
    suppliers_modified_at_to Nullable(DateTime64(6, 'UTC')),
    warehouses_modified_at_from Nullable(DateTime64(6, 'UTC')),
    warehouses_modified_at_to Nullable(DateTime64(6, 'UTC'))
)
ENGINE = ReplacingMergeTree(state_version)
ORDER BY batch_id;
