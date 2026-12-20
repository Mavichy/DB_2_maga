-- Операционная база «Склад». Документ, его позиции, движения и остатки
-- должны записываться одной транзакцией прикладного кода.

-- Справочники категорий, товаров, поставщиков и складов.
CREATE TABLE categories (
    category_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    category_code TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    modified_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE products (
    product_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    category_id BIGINT NOT NULL REFERENCES categories (category_id),
    sku TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    unit_of_measure TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    modified_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE suppliers (
    supplier_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    supplier_code TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    modified_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE warehouses (
    warehouse_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    warehouse_code TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    modified_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Заголовки и позиции выполненных поступлений.
CREATE TABLE receipts (
    receipt_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    document_no TEXT NOT NULL UNIQUE,
    supplier_id BIGINT NOT NULL REFERENCES suppliers (supplier_id),
    warehouse_id BIGINT NOT NULL REFERENCES warehouses (warehouse_id),
    receipt_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE receipt_items (
    receipt_item_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    receipt_id BIGINT NOT NULL REFERENCES receipts (receipt_id),
    line_no INTEGER NOT NULL CHECK (line_no > 0),
    product_id BIGINT NOT NULL REFERENCES products (product_id),
    quantity NUMERIC(14,3) NOT NULL CHECK (quantity > 0),
    unit_cost NUMERIC(14,2) NOT NULL CHECK (unit_cost >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (receipt_id, line_no)
);

-- Заголовки и позиции выполненных отгрузок.
CREATE TABLE shipments (
    shipment_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    document_no TEXT NOT NULL UNIQUE,
    warehouse_id BIGINT NOT NULL REFERENCES warehouses (warehouse_id),
    shipment_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE shipment_items (
    shipment_item_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    shipment_id BIGINT NOT NULL REFERENCES shipments (shipment_id),
    line_no INTEGER NOT NULL CHECK (line_no > 0),
    product_id BIGINT NOT NULL REFERENCES products (product_id),
    quantity NUMERIC(14,3) NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(14,2) NOT NULL CHECK (unit_price >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (shipment_id, line_no)
);

-- Одно перемещение связывает два разных склада; каждая позиция даёт одно движение.
CREATE TABLE stock_transfers (
    transfer_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    document_no TEXT NOT NULL UNIQUE,
    source_warehouse_id BIGINT NOT NULL REFERENCES warehouses (warehouse_id),
    destination_warehouse_id BIGINT NOT NULL REFERENCES warehouses (warehouse_id),
    transfer_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (source_warehouse_id <> destination_warehouse_id)
);

CREATE TABLE transfer_items (
    transfer_item_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transfer_id BIGINT NOT NULL REFERENCES stock_transfers (transfer_id),
    line_no INTEGER NOT NULL CHECK (line_no > 0),
    product_id BIGINT NOT NULL REFERENCES products (product_id),
    quantity NUMERIC(14,3) NOT NULL CHECK (quantity > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (transfer_id, line_no)
);

-- Единый добавочный журнал: ровно одна ссылка на позицию и допустимые
-- склады определяются типом движения. Для перемещения запись только одна.
CREATE TABLE stock_movements (
    movement_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    product_id BIGINT NOT NULL REFERENCES products (product_id),
    movement_type TEXT NOT NULL CHECK (movement_type IN ('receipt', 'shipment', 'transfer')),
    quantity NUMERIC(14,3) NOT NULL CHECK (quantity > 0),
    movement_at TIMESTAMPTZ NOT NULL,
    source_warehouse_id BIGINT REFERENCES warehouses (warehouse_id),
    destination_warehouse_id BIGINT REFERENCES warehouses (warehouse_id),
    receipt_item_id BIGINT UNIQUE REFERENCES receipt_items (receipt_item_id),
    shipment_item_id BIGINT UNIQUE REFERENCES shipment_items (shipment_item_id),
    transfer_item_id BIGINT UNIQUE REFERENCES transfer_items (transfer_item_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT stock_movements_one_item CHECK (
        num_nonnulls(receipt_item_id, shipment_item_id, transfer_item_id) = 1
    ),
    CONSTRAINT stock_movements_type_and_warehouses CHECK (
        (movement_type = 'receipt'
            AND receipt_item_id IS NOT NULL
            AND source_warehouse_id IS NULL
            AND destination_warehouse_id IS NOT NULL)
        OR (movement_type = 'shipment'
            AND shipment_item_id IS NOT NULL
            AND source_warehouse_id IS NOT NULL
            AND destination_warehouse_id IS NULL)
        OR (movement_type = 'transfer'
            AND transfer_item_id IS NOT NULL
            AND source_warehouse_id IS NOT NULL
            AND destination_warehouse_id IS NOT NULL
            AND source_warehouse_id <> destination_warehouse_id)
    )
);

-- Текущий остаток одной пары «склад — товар»; отсутствие строки означает ноль.
CREATE TABLE stock_balances (
    warehouse_id BIGINT NOT NULL REFERENCES warehouses (warehouse_id),
    product_id BIGINT NOT NULL REFERENCES products (product_id),
    quantity NUMERIC(14,3) NOT NULL CHECK (quantity >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    modified_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (warehouse_id, product_id)
);

-- Общая отметка времени изменений только для изменяемых таблиц.
CREATE FUNCTION set_modified_at() RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.modified_at := CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$;

CREATE TRIGGER categories_set_modified_at
BEFORE UPDATE ON categories
FOR EACH ROW EXECUTE FUNCTION set_modified_at();

CREATE TRIGGER products_set_modified_at
BEFORE UPDATE ON products
FOR EACH ROW EXECUTE FUNCTION set_modified_at();

CREATE TRIGGER suppliers_set_modified_at
BEFORE UPDATE ON suppliers
FOR EACH ROW EXECUTE FUNCTION set_modified_at();

CREATE TRIGGER warehouses_set_modified_at
BEFORE UPDATE ON warehouses
FOR EACH ROW EXECUTE FUNCTION set_modified_at();

CREATE TRIGGER stock_balances_set_modified_at
BEFORE UPDATE ON stock_balances
FOR EACH ROW EXECUTE FUNCTION set_modified_at();

-- Изменяемые справочники и остатки: выборка по watermark modified_at.
CREATE INDEX categories_modified_at_idx ON categories (modified_at);
CREATE INDEX products_modified_at_idx ON products (modified_at);
CREATE INDEX suppliers_modified_at_idx ON suppliers (modified_at);
CREATE INDEX warehouses_modified_at_idx ON warehouses (modified_at);
CREATE INDEX stock_balances_modified_at_idx ON stock_balances (modified_at);

-- Внешние ключи на стороне дочерних таблиц: связи и проверки ссылок.
-- PK и UNIQUE уже индексируют свои столбцы, поэтому их не повторяем.
CREATE INDEX products_category_id_idx ON products (category_id);
CREATE INDEX receipts_supplier_id_idx ON receipts (supplier_id);
CREATE INDEX receipts_warehouse_id_idx ON receipts (warehouse_id);
CREATE INDEX receipt_items_product_id_idx ON receipt_items (product_id);
CREATE INDEX shipments_warehouse_id_idx ON shipments (warehouse_id);
CREATE INDEX shipment_items_product_id_idx ON shipment_items (product_id);
CREATE INDEX stock_transfers_source_warehouse_id_idx ON stock_transfers (source_warehouse_id);
CREATE INDEX stock_transfers_destination_warehouse_id_idx ON stock_transfers (destination_warehouse_id);
CREATE INDEX transfer_items_product_id_idx ON transfer_items (product_id);
CREATE INDEX stock_movements_product_id_idx ON stock_movements (product_id);
CREATE INDEX stock_movements_source_warehouse_id_idx ON stock_movements (source_warehouse_id);
CREATE INDEX stock_movements_destination_warehouse_id_idx ON stock_movements (destination_warehouse_id);
CREATE INDEX stock_balances_product_id_idx ON stock_balances (product_id);

-- Отбор истории движений по времени для основных аналитических запросов.
CREATE INDEX stock_movements_movement_at_idx ON stock_movements (movement_at);
