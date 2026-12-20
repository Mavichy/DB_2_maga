from contextlib import nullcontext
from datetime import datetime
from decimal import Decimal, InvalidOperation

from psycopg import Connection
from psycopg.pq import TransactionStatus


def _operation_transaction(conn: Connection, use_savepoint: bool):
    if use_savepoint:
        return conn.transaction()
    if conn.info.transaction_status != TransactionStatus.INTRANS:
        raise RuntimeError("Для use_savepoint=False нужна открытая транзакция без ошибок.")
    return nullcontext()


def create_receipt(
    conn: Connection,
    document_no: str,
    supplier_id: int,
    warehouse_id: int,
    receipt_at: datetime,
    items: list[dict[str, int | Decimal | str]],
    *,
    use_savepoint: bool = True,
) -> int:
    """Создаёт поступление и возвращает его ID.

    Каждая позиция содержит product_id, quantity и unit_cost.
    В открытой транзакции по умолчанию используется точка сохранения.
    При use_savepoint=False за откат отвечает вызывающий код.
    """
    if not items:
        raise ValueError("Поступление должно содержать хотя бы одну позицию.")

    lines = []
    for line_no, item in enumerate(items, start=1):
        try:
            quantity = Decimal(str(item["quantity"]))
            unit_cost = Decimal(str(item["unit_cost"]))
        except InvalidOperation:
            raise ValueError(f"Позиция {line_no}: укажите числовые количество и цену.") from None
        if not quantity.is_finite() or quantity <= 0:
            raise ValueError(f"Позиция {line_no}: количество должно быть больше нуля.")
        if not unit_cost.is_finite() or unit_cost < 0:
            raise ValueError(f"Позиция {line_no}: цена должна быть неотрицательной.")
        lines.append((line_no, item["product_id"], quantity, unit_cost))

    with _operation_transaction(conn, use_savepoint), conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO receipts (document_no, supplier_id, warehouse_id, receipt_at)
            VALUES (%s, %s, %s, %s)
            RETURNING receipt_id, warehouse_id, receipt_at
            """,
            (document_no, supplier_id, warehouse_id, receipt_at),
        )
        receipt_id, destination_warehouse_id, movement_at = cursor.fetchone()

        for line_no, product_id, quantity, unit_cost in lines:
            cursor.execute(
                """
                INSERT INTO receipt_items
                    (receipt_id, line_no, product_id, quantity, unit_cost)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING receipt_item_id, product_id, quantity
                """,
                (receipt_id, line_no, product_id, quantity, unit_cost),
            )
            # Берём количество после приведения к NUMERIC(14,3) в PostgreSQL.
            receipt_item_id, stored_product_id, stored_quantity = cursor.fetchone()

            cursor.execute(
                """
                INSERT INTO stock_movements (
                    product_id, movement_type, quantity, movement_at,
                    source_warehouse_id, destination_warehouse_id,
                    receipt_item_id, shipment_item_id, transfer_item_id
                )
                VALUES (%s, 'receipt', %s, %s, NULL, %s, %s, NULL, NULL)
                """,
                (
                    stored_product_id,
                    stored_quantity,
                    movement_at,
                    destination_warehouse_id,
                    receipt_item_id,
                ),
            )
            cursor.execute(
                """
                INSERT INTO stock_balances (warehouse_id, product_id, quantity)
                VALUES (%s, %s, %s)
                ON CONFLICT (warehouse_id, product_id) DO UPDATE
                SET quantity = stock_balances.quantity + EXCLUDED.quantity
                """,
                (destination_warehouse_id, stored_product_id, stored_quantity),
            )

    return receipt_id


def create_shipment(
    conn: Connection,
    document_no: str,
    warehouse_id: int,
    shipment_at: datetime,
    items: list[dict[str, int | Decimal | str]],
    *,
    use_savepoint: bool = True,
) -> int:
    """Создаёт отгрузку и возвращает её ID.

    Каждая позиция содержит product_id, quantity и unit_price.
    В открытой транзакции по умолчанию используется точка сохранения.
    При use_savepoint=False за откат отвечает вызывающий код.
    """
    if not items:
        raise ValueError("Отгрузка должна содержать хотя бы одну позицию.")

    lines = []
    for line_no, item in enumerate(items, start=1):
        try:
            quantity = Decimal(str(item["quantity"]))
            unit_price = Decimal(str(item["unit_price"]))
        except InvalidOperation:
            raise ValueError(f"Позиция {line_no}: укажите числовые количество и цену.") from None
        if not quantity.is_finite() or quantity <= 0:
            raise ValueError(f"Позиция {line_no}: количество должно быть больше нуля.")
        if not unit_price.is_finite() or unit_price < 0:
            raise ValueError(f"Позиция {line_no}: цена должна быть неотрицательной.")
        lines.append((line_no, item["product_id"], quantity, unit_price))

    with _operation_transaction(conn, use_savepoint), conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO shipments (document_no, warehouse_id, shipment_at)
            VALUES (%s, %s, %s)
            RETURNING shipment_id, warehouse_id, shipment_at
            """,
            (document_no, warehouse_id, shipment_at),
        )
        shipment_id, source_warehouse_id, movement_at = cursor.fetchone()

        for line_no, product_id, quantity, unit_price in lines:
            cursor.execute(
                """
                INSERT INTO shipment_items
                    (shipment_id, line_no, product_id, quantity, unit_price)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING shipment_item_id, product_id, quantity
                """,
                (shipment_id, line_no, product_id, quantity, unit_price),
            )
            # Списание и движение используют количество, сохранённое в позиции.
            shipment_item_id, stored_product_id, stored_quantity = cursor.fetchone()

            cursor.execute(
                """
                UPDATE stock_balances
                SET quantity = quantity - %s
                WHERE warehouse_id = %s AND product_id = %s AND quantity >= %s
                RETURNING quantity
                """,
                (stored_quantity, source_warehouse_id, stored_product_id, stored_quantity),
            )
            if cursor.fetchone() is None:
                raise ValueError(
                    f"Позиция {line_no}: недостаточно товара {stored_product_id} "
                    f"на складе {source_warehouse_id}. Требуется {stored_quantity}."
                )

            cursor.execute(
                """
                INSERT INTO stock_movements (
                    product_id, movement_type, quantity, movement_at,
                    source_warehouse_id, destination_warehouse_id,
                    receipt_item_id, shipment_item_id, transfer_item_id
                )
                VALUES (%s, 'shipment', %s, %s, %s, NULL, NULL, %s, NULL)
                """,
                (
                    stored_product_id,
                    stored_quantity,
                    movement_at,
                    source_warehouse_id,
                    shipment_item_id,
                ),
            )

    return shipment_id


def create_transfer(
    conn: Connection,
    document_no: str,
    source_warehouse_id: int,
    destination_warehouse_id: int,
    transfer_at: datetime,
    items: list[dict[str, int | Decimal | str]],
    *,
    use_savepoint: bool = True,
) -> int:
    """Создаёт перемещение и возвращает его ID.

    Каждая позиция содержит product_id и quantity.
    В открытой транзакции по умолчанию используется точка сохранения.
    При use_savepoint=False за откат отвечает вызывающий код.
    """
    if source_warehouse_id == destination_warehouse_id:
        raise ValueError("Склады источника и назначения должны различаться.")
    if not items:
        raise ValueError("Перемещение должно содержать хотя бы одну позицию.")

    lines = []
    for line_no, item in enumerate(items, start=1):
        try:
            quantity = Decimal(str(item["quantity"]))
        except InvalidOperation:
            raise ValueError(f"Позиция {line_no}: укажите числовое количество.") from None
        if not quantity.is_finite() or quantity <= 0:
            raise ValueError(f"Позиция {line_no}: количество должно быть больше нуля.")
        lines.append((line_no, item["product_id"], quantity))

    with _operation_transaction(conn, use_savepoint), conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO stock_transfers (
                document_no, source_warehouse_id, destination_warehouse_id, transfer_at
            )
            VALUES (%s, %s, %s, %s)
            RETURNING transfer_id, source_warehouse_id, destination_warehouse_id, transfer_at
            """,
            (document_no, source_warehouse_id, destination_warehouse_id, transfer_at),
        )
        transfer_id, source_id, destination_id, movement_at = cursor.fetchone()

        for line_no, product_id, quantity in lines:
            cursor.execute(
                """
                INSERT INTO transfer_items (transfer_id, line_no, product_id, quantity)
                VALUES (%s, %s, %s, %s)
                RETURNING transfer_item_id, product_id, quantity
                """,
                (transfer_id, line_no, product_id, quantity),
            )
            # Оба остатка и движение используют сохранённое количество позиции.
            transfer_item_id, stored_product_id, stored_quantity = cursor.fetchone()

            cursor.execute(
                """
                UPDATE stock_balances
                SET quantity = quantity - %s
                WHERE warehouse_id = %s AND product_id = %s AND quantity >= %s
                RETURNING quantity
                """,
                (stored_quantity, source_id, stored_product_id, stored_quantity),
            )
            if cursor.fetchone() is None:
                raise ValueError(
                    f"Позиция {line_no}: недостаточно товара {stored_product_id} "
                    f"на складе {source_id}. Требуется {stored_quantity}."
                )

            cursor.execute(
                """
                INSERT INTO stock_balances (warehouse_id, product_id, quantity)
                VALUES (%s, %s, %s)
                ON CONFLICT (warehouse_id, product_id) DO UPDATE
                SET quantity = stock_balances.quantity + EXCLUDED.quantity
                """,
                (destination_id, stored_product_id, stored_quantity),
            )
            cursor.execute(
                """
                INSERT INTO stock_movements (
                    product_id, movement_type, quantity, movement_at,
                    source_warehouse_id, destination_warehouse_id,
                    receipt_item_id, shipment_item_id, transfer_item_id
                )
                VALUES (%s, 'transfer', %s, %s, %s, %s, NULL, NULL, %s)
                """,
                (
                    stored_product_id,
                    stored_quantity,
                    movement_at,
                    source_id,
                    destination_id,
                    transfer_item_id,
                ),
            )

    return transfer_id
