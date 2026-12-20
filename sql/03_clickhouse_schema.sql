CREATE DATABASE IF NOT EXISTS warehouse_dwh;

-- Текущие атрибуты товара и его категории.
CREATE TABLE warehouse_dwh.dim_product (
    product_id Int64,
    sku String,
    name String,
    unit_of_measure String,
    category_code String,
    category_name String,
    source_modified_at DateTime64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(source_modified_at)
ORDER BY product_id;

-- Текущие атрибуты поставщика для анализа поступлений.
CREATE TABLE warehouse_dwh.dim_supplier (
    supplier_id Int64,
    supplier_code String,
    name String,
    source_modified_at DateTime64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(source_modified_at)
ORDER BY supplier_id;

-- Справочник складов для обеих ролей в движении.
CREATE TABLE warehouse_dwh.dim_warehouse (
    warehouse_id Int64,
    warehouse_code String,
    name String,
    source_modified_at DateTime64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(source_modified_at)
ORDER BY warehouse_id;

-- Одно движение PostgreSQL на строку, включая перемещение между складами.
CREATE TABLE warehouse_dwh.fact_stock_movement (
    movement_id Int64,
    movement_at DateTime64(6, 'UTC'),
    movement_type LowCardinality(String),
    product_id Int64,
    source_warehouse_id Nullable(Int64),
    destination_warehouse_id Nullable(Int64),
    supplier_id Nullable(Int64),
    document_no String,
    quantity Decimal(14,3),
    unit_amount Nullable(Decimal(14,2))
)
ENGINE = MergeTree
ORDER BY (movement_at, movement_id);
