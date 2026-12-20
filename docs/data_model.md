# Логическая модель OLTP-базы «Склад»

Модель описывает предметную область и OLTP-источник по §2-3 ТЗ. [DDL PostgreSQL](../sql/01_oltp_schema.sql), [код складских операций](../src/operations.py).

## 1. Назначение и границы OLTP-модели

12 таблиц хранят справочники, документы поступления, отгрузки и перемещения, журнал движений и текущие остатки. Документ считается проведенным после фиксации транзакции. Отдельных статусов документа нет.

## 2. ER-диаграмма

```mermaid
erDiagram
    categories ||--o{ products : categorizes
    suppliers ||--o{ receipts : supplies
    warehouses ||--o{ receipts : receives
    receipts ||--|{ receipt_items : contains
    products ||--o{ receipt_items : received
    warehouses ||--o{ shipments : ships
    shipments ||--|{ shipment_items : contains
    products ||--o{ shipment_items : shipped
    warehouses ||--o{ stock_transfers : source
    warehouses ||--o{ stock_transfers : destination
    stock_transfers ||--|{ transfer_items : contains
    products ||--o{ transfer_items : transferred
    receipt_items o|--|| stock_movements : creates
    shipment_items o|--|| stock_movements : creates
    transfer_items o|--|| stock_movements : creates
    products ||--o{ stock_movements : moves
    warehouses o|--o{ stock_movements : movement_source
    warehouses o|--o{ stock_movements : movement_destination
    warehouses ||--o{ stock_balances : holds
    products ||--o{ stock_balances : stocked

    categories {
        bigint category_id PK
        text category_code UK
        text name
        timestamptz created_at
        timestamptz modified_at
    }
    products {
        bigint product_id PK
        bigint category_id FK
        text sku UK
        text name
        text unit_of_measure
        timestamptz created_at
        timestamptz modified_at
    }
    suppliers {
        bigint supplier_id PK
        text supplier_code UK
        text name
        timestamptz created_at
        timestamptz modified_at
    }
    warehouses {
        bigint warehouse_id PK
        text warehouse_code UK
        text name
        timestamptz created_at
        timestamptz modified_at
    }
    receipts {
        bigint receipt_id PK
        text document_no UK
        bigint supplier_id FK
        bigint warehouse_id FK
        timestamptz receipt_at
        timestamptz created_at
    }
    receipt_items {
        bigint receipt_item_id PK
        bigint receipt_id FK
        integer line_no
        bigint product_id FK
        numeric quantity
        numeric unit_cost
        timestamptz created_at
    }
    shipments {
        bigint shipment_id PK
        text document_no UK
        bigint warehouse_id FK
        timestamptz shipment_at
        timestamptz created_at
    }
    shipment_items {
        bigint shipment_item_id PK
        bigint shipment_id FK
        integer line_no
        bigint product_id FK
        numeric quantity
        numeric unit_price
        timestamptz created_at
    }
    stock_transfers {
        bigint transfer_id PK
        text document_no UK
        bigint source_warehouse_id FK
        bigint destination_warehouse_id FK
        timestamptz transfer_at
        timestamptz created_at
    }
    transfer_items {
        bigint transfer_item_id PK
        bigint transfer_id FK
        integer line_no
        bigint product_id FK
        numeric quantity
        timestamptz created_at
    }
    stock_movements {
        bigint movement_id PK
        bigint product_id FK
        text movement_type
        numeric quantity
        timestamptz movement_at
        bigint source_warehouse_id FK
        bigint destination_warehouse_id FK
        bigint receipt_item_id FK
        bigint shipment_item_id FK
        bigint transfer_item_id FK
        timestamptz created_at
    }
    stock_balances {
        bigint warehouse_id PK, FK
        bigint product_id PK, FK
        numeric quantity
        timestamptz created_at
        timestamptz modified_at
    }
```

## 3. Сущности

| Таблица | Назначение и основные поля |
|---|---|
| `categories` | Справочник категорий: `category_id`, `category_code`, `name`, `created_at`, `modified_at`. |
| `products` | Справочник товаров: `product_id`, `category_id`, `sku`, `name`, `unit_of_measure`, `created_at`, `modified_at`. |
| `suppliers` | Справочник поставщиков: `supplier_id`, `supplier_code`, `name`, `created_at`, `modified_at`. |
| `warehouses` | Справочник складов: `warehouse_id`, `warehouse_code`, `name`, `created_at`, `modified_at`. |
| `receipts` | Заголовок поступления: `receipt_id`, `document_no`, `supplier_id`, `warehouse_id`, `receipt_at`, `created_at`. |
| `receipt_items` | Позиция поступления: `receipt_item_id`, `receipt_id`, `line_no`, `product_id`, `quantity NUMERIC(14,3)`, `unit_cost NUMERIC(14,2)`, `created_at`. |
| `shipments` | Заголовок отгрузки: `shipment_id`, `document_no`, `warehouse_id`, `shipment_at`, `created_at`. |
| `shipment_items` | Позиция отгрузки: `shipment_item_id`, `shipment_id`, `line_no`, `product_id`, `quantity NUMERIC(14,3)`, `unit_price NUMERIC(14,2)`, `created_at`. |
| `stock_transfers` | Заголовок перемещения: `transfer_id`, `document_no`, `source_warehouse_id`, `destination_warehouse_id`, `transfer_at`, `created_at`. |
| `transfer_items` | Позиция перемещения: `transfer_item_id`, `transfer_id`, `line_no`, `product_id`, `quantity NUMERIC(14,3)`, `created_at`. |
| `stock_movements` | Один факт движения на одну позицию: `movement_id`, `product_id`, `movement_type`, `quantity NUMERIC(14,3)`, `movement_at`, `source_warehouse_id`, `destination_warehouse_id`, `receipt_item_id`, `shipment_item_id`, `transfer_item_id`, `created_at`. |
| `stock_balances` | Текущий остаток товара на складе: `warehouse_id`, `product_id`, `quantity NUMERIC(14,3)`, `created_at`, `modified_at`. |

Цену операции получают из позиции поступления или отгрузки.

## 4. Первичные и внешние ключи

У 11 таблиц первичный ключ `*_id`. У `stock_balances` составной ключ `(warehouse_id, product_id)`. Связи по внешним ключам указаны на диаграмме.

Бизнес-коды `category_code`, `sku`, `supplier_code` и `warehouse_code` обязательны и уникальны в своих таблицах. `document_no` уникален внутри вида документа. Положительный `line_no` уникален внутри своего документа. Это позволяет искать сущности по кодам и номерам независимо от технических ID.

## 5. Основные ограничения целостности

- **SQL.** `NOT NULL` запрещает отсутствующие обязательные значения, `FOREIGN KEY` проверяет ссылки, `UNIQUE` защищает коды и номера. Каждая заполненная ссылка на позицию в журнале уникальна в своем столбце. `CHECK` требует положительные количества в позициях и движениях, неотрицательные цены и остатки, разные склады у перемещения и одну ссылку на позицию согласно типу движения.
- **Приложение.** В одной транзакции создается документ хотя бы с одной позицией. Для каждого движения товар и количество берутся из позиции, время и склады - из заголовка. При расходе условный `UPDATE` проверяет запас. Приложение считает проведенные документы, позиции и движения неизменяемыми. Ручная правка может нарушить согласованность с остатками.
- **ETL.** Проверка качества выявляет пустые строки и пробелы в обязательных текстовых полях извлеченных данных.

## 6. Логика складских операций

| Движение | Ссылка на позицию | Склады и изменение остатка |
|---|---|---|
| `receipt` | `receipt_item_id` | Только назначение, остаток увеличивается. |
| `shipment` | `shipment_item_id` | Только источник, остаток уменьшается. |
| `transfer` | `transfer_item_id` | Один факт с двумя складами. Остаток источника уменьшается, назначения увеличивается на ту же величину. |

`movement_at` берется из заголовка документа.

## 7. Журнал движений и текущие остатки

`stock_movements` хранит историю. Знак прихода или расхода определяется складом и типом операции. `stock_balances` хранит текущее количество по складу и товару. Отсутствие строки означает нулевой остаток.

## 8. Нормализация и 3НФ

Справочники, заголовки и позиции документов нормализованы до 3НФ. Категория вынесена из товара, поставщик и склад - из позиции в заголовок.

Журнал повторяет часть полей позиции и заголовка, чтобы движение можно было читать отдельно. Текущий остаток хранится как производное состояние для быстрой проверки запаса. Эти данные поддерживаются той же транзакцией, которая проводит документ.

## 9. Технические атрибуты для ETL

Даты операций, `created_at` и `modified_at` хранятся как `TIMESTAMPTZ`. Триггеры обновляют `modified_at` у справочников и остатков. ETL извлекает новые движения по `movement_id`, а изменения справочников по `modified_at`. [Границы извлечения](architecture.md#границы-извлечения).
