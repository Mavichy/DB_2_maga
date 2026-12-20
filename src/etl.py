import argparse
import json
import sys
from contextlib import closing
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from itertools import islice
from uuid import uuid4

from psycopg import IsolationLevel
from psycopg.rows import dict_row

from src.db import get_ch_client, get_pg_connection


BATCH_SIZE = 5_000
BOUND_KEYS = (
    "movement_id",
    "products_modified_at",
    "categories_modified_at",
    "suppliers_modified_at",
    "warehouses_modified_at",
)
STAGING_COLUMNS = (
    "batch_id", "source_name", "source_id", "extracted_at",
    "source_modified_at", "row_no", "payload",
)
BOUND_COLUMNS = tuple(f"{key}_{edge}" for key in BOUND_KEYS for edge in ("from", "to"))
RUN_COLUMNS = (
    "batch_id", "state_version", "mode", "started_at", "finished_at", "status",
    "rows_read", "rows_loaded", "rows_rejected", "error_message",
    *BOUND_COLUMNS,
)

MOVEMENTS_SQL = """
    SELECT m.movement_id AS source_id, m.created_at AS source_modified_at, m.*,
           p.product_id AS product_found_id,
           sw.warehouse_id AS source_warehouse_found_id,
           dw.warehouse_id AS destination_warehouse_found_id,
           ri.receipt_item_id AS receipt_item_found_id,
           ri.receipt_id, ri.line_no AS receipt_line_no, ri.product_id AS receipt_product_id,
           ri.quantity AS receipt_quantity, ri.unit_cost,
           r.receipt_id AS receipt_found_id, r.document_no AS receipt_document_no,
           r.warehouse_id AS receipt_warehouse_id, r.supplier_id AS receipt_supplier_id,
           r.receipt_at, s.supplier_id AS supplier_found_id,
           si.shipment_item_id AS shipment_item_found_id,
           si.shipment_id, si.line_no AS shipment_line_no, si.product_id AS shipment_product_id,
           si.quantity AS shipment_quantity, si.unit_price,
           sh.shipment_id AS shipment_found_id, sh.document_no AS shipment_document_no,
           sh.warehouse_id AS shipment_warehouse_id, sh.shipment_at,
           ti.transfer_item_id AS transfer_item_found_id,
           ti.transfer_id, ti.line_no AS transfer_line_no, ti.product_id AS transfer_product_id,
           ti.quantity AS transfer_quantity,
           t.transfer_id AS transfer_found_id, t.document_no AS transfer_document_no,
           t.source_warehouse_id AS transfer_source_warehouse_id,
           t.destination_warehouse_id AS transfer_destination_warehouse_id,
           t.transfer_at
    FROM stock_movements m
    LEFT JOIN products p ON p.product_id = m.product_id
    LEFT JOIN warehouses sw ON sw.warehouse_id = m.source_warehouse_id
    LEFT JOIN warehouses dw ON dw.warehouse_id = m.destination_warehouse_id
    LEFT JOIN receipt_items ri ON ri.receipt_item_id = m.receipt_item_id
    LEFT JOIN receipts r ON r.receipt_id = ri.receipt_id
    LEFT JOIN suppliers s ON s.supplier_id = r.supplier_id
    LEFT JOIN shipment_items si ON si.shipment_item_id = m.shipment_item_id
    LEFT JOIN shipments sh ON sh.shipment_id = si.shipment_id
    LEFT JOIN transfer_items ti ON ti.transfer_item_id = m.transfer_item_id
    LEFT JOIN stock_transfers t ON t.transfer_id = ti.transfer_id
    WHERE (%(movement_id_from)s::bigint IS NULL OR m.movement_id > %(movement_id_from)s)
      AND m.movement_id <= %(movement_id_to)s
    ORDER BY m.movement_id
    LIMIT %(row_limit)s
"""

PRODUCTS_SQL = """
    SELECT p.product_id AS source_id,
           greatest(p.modified_at, c.modified_at) AS source_modified_at,
           p.*, c.category_id AS category_found_id, c.category_code,
           c.name AS category_name, c.modified_at AS category_modified_at
    FROM products p
    LEFT JOIN categories c ON c.category_id = p.category_id
    WHERE (
        (%(products_modified_at_from)s::timestamptz IS NULL
            OR p.modified_at >= %(products_modified_at_from)s)
        AND p.modified_at <= %(products_modified_at_to)s
    ) OR (
        (%(categories_modified_at_from)s::timestamptz IS NULL
            OR c.modified_at >= %(categories_modified_at_from)s)
        AND c.modified_at <= %(categories_modified_at_to)s
    )
    ORDER BY source_modified_at, p.product_id
    LIMIT %(row_limit)s
"""


def read_last_successful_bounds(ch):
    """Возвращает подтверждённые верхние границы или None, если их ещё нет."""
    columns = ", ".join(f"{key}_to" for key in BOUND_KEYS)
    rows = ch.query(f"""
        SELECT {columns}
        FROM warehouse_dwh.etl_runs FINAL
        WHERE status = 'success' AND finished_at IS NOT NULL
        ORDER BY finished_at DESC, started_at DESC, batch_id DESC
        LIMIT 1
    """).result_rows
    if not rows:
        return None
    return {
        key: _utc(value) if isinstance(value, datetime) else value
        for key, value in zip(BOUND_KEYS, rows[0], strict=True)
    }


def read_upper_bounds(pg):
    row = pg.execute("""
        SELECT (SELECT max(movement_id) FROM stock_movements),
               (SELECT max(modified_at) FROM products),
               (SELECT max(modified_at) FROM categories),
               (SELECT max(modified_at) FROM suppliers),
               (SELECT max(modified_at) FROM warehouses)
    """).fetchone()
    return dict(zip(BOUND_KEYS, row, strict=True))


def _utc(value):
    # ClickHouse Connect может вернуть метку UTC без tzinfo.
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _json_value(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return _utc(value).isoformat(timespec="microseconds")
    raise TypeError(f"Неподдерживаемый тип в staging: {type(value).__name__}")


def _source_queries():
    # Имена таблиц и ключей заданы схемой. Границы передаются параметрами.
    for source, id_column in (
        ("categories", "category_id"),
        ("suppliers", "supplier_id"),
        ("warehouses", "warehouse_id"),
    ):
        yield source, f"""
            SELECT {id_column} AS source_id, modified_at AS source_modified_at, *
            FROM {source}
            WHERE (%({source}_modified_at_from)s::timestamptz IS NULL
                OR modified_at >= %({source}_modified_at_from)s)
              AND modified_at <= %({source}_modified_at_to)s
            ORDER BY modified_at, {id_column}
            LIMIT %(row_limit)s
        """
    yield "products", PRODUCTS_SQL
    yield "stock_movements", MOVEMENTS_SQL


def read_source_batches(pg, bounds, limit_per_source=None):
    """Читает каждый поток серверным курсором и возвращает пакеты строк."""
    parameters = {**bounds, "row_limit": limit_per_source}
    for source_name, query in _source_queries():
        with pg.cursor(name=f"etl_{source_name}", row_factory=dict_row) as cursor:
            cursor.execute(query, parameters)
            while rows := cursor.fetchmany(BATCH_SIZE):
                yield source_name, rows


def write_staging_batch(ch, batch_id, source_name, rows, first_row_no):
    extracted_at = datetime.now(UTC)
    values = []
    for row_no, row in enumerate(rows, start=first_row_no):
        payload = {key: value for key, value in row.items() if key not in ("source_id", "source_modified_at")}
        values.append((
            batch_id, source_name, row["source_id"], extracted_at,
            row["source_modified_at"], row_no,
            json.dumps(payload, default=_json_value, ensure_ascii=False),
        ))
    ch.insert("warehouse_dwh.stg_extract", values, column_names=STAGING_COLUMNS)


def write_extract_run(
    ch, batch_id, mode, started_at, bounds, *, rows_read=0, rows_rejected=0, error_message=None,
):
    """Записывает начало запуска либо его отказ."""
    failed = error_message is not None
    values = (
        batch_id, 2 if failed else 1, mode, started_at,
        datetime.now(UTC) if failed else None, "failed" if failed else "running",
        rows_read, 0, rows_rejected, error_message,
        *(bounds.get(name) for name in BOUND_COLUMNS),
    )
    ch.insert("warehouse_dwh.etl_runs", [values], column_names=RUN_COLUMNS)


def extract_to_staging(mode, *, limit_per_source=None):
    """Извлекает данные. Лимит используется только для пробной выборки."""
    if mode not in ("initial", "incremental"):
        raise ValueError("Режим извлечения должен быть initial или incremental.")
    if limit_per_source is not None and limit_per_source <= 0:
        raise ValueError("Лимит должен быть положительным.")

    batch_id = uuid4()
    started_at = datetime.now(UTC)
    bounds = {}
    rows_read = 0
    with closing(get_ch_client()) as ch:
        try:
            lower = read_last_successful_bounds(ch) if mode == "incremental" else {}
            if lower is None:
                raise ValueError("Для incremental нужна успешная первичная загрузка.")
            bounds.update({f"{key}_from": lower.get(key) for key in BOUND_KEYS})
            with get_pg_connection() as pg:
                pg.isolation_level = IsolationLevel.REPEATABLE_READ
                pg.read_only = True
                upper = read_upper_bounds(pg)
                bounds.update({f"{key}_to": value for key, value in upper.items()})
                # Пробная выборка не сохраняет в журнале границы для подтверждения.
                write_extract_run(ch, batch_id, mode, started_at, bounds if limit_per_source is None else {})
                for source_name, rows in read_source_batches(pg, bounds, limit_per_source):
                    first_row_no = rows_read + 1
                    rows_read += len(rows)
                    write_staging_batch(ch, batch_id, source_name, rows, first_row_no)
        except Exception as error:
            try:
                write_extract_run(
                    ch, batch_id, mode, started_at, bounds if limit_per_source is None else {},
                    rows_read=rows_read,
                    error_message=f"{type(error).__name__}: {error}"[:1_000],
                )
            except Exception as log_error:
                error.add_note(f"Не удалось записать отказ в etl_runs: {type(log_error).__name__}")
            raise

    return {
        "batch_id": batch_id, "mode": mode, "started_at": started_at, "rows_read": rows_read,
        "bounds": bounds, "sample": limit_per_source is not None,
    }


REFERENCE_FIELDS = {
    "categories": (None, "category_id", "category_code"),
    "products": ("dim_product", "product_id", "sku"),
    "suppliers": ("dim_supplier", "supplier_id", "supplier_code"),
    "warehouses": ("dim_warehouse", "warehouse_id", "warehouse_code"),
}
MOVEMENT_TYPES = ("receipt", "shipment", "transfer")
QUARANTINE_COLUMNS = (
    "batch_id", "source_name", "source_id", "rejected_at", "error_code", "error_message", "payload",
)


def read_staging_batches(ch, batch_id):
    """Читает справочники, затем движения в хронологическом порядке."""
    with ch.query_rows_stream("""
        SELECT source_name, source_id, source_modified_at, payload
        FROM warehouse_dwh.stg_extract
        WHERE batch_id = {batch_id:UUID}
        ORDER BY source_name = 'stock_movements',
                 parseDateTime64BestEffortOrNull(JSONExtractString(payload, 'movement_at'), 6, 'UTC'),
                 source_id, row_no
    """, parameters={"batch_id": str(batch_id)}) as stream:
        while rows := list(islice(stream, BATCH_SIZE)):
            yield rows


def _duplicate_keys(ch, batch_id):
    # Группируем всю порцию, даже если совпадающие строки пришли в разных пакетах.
    rows = ch.query("""
        SELECT source_name, key.1, key.2
        FROM warehouse_dwh.stg_extract
        ARRAY JOIN [
            tuple('source_id', ifNull(toString(source_id), '')),
            tuple('business_code', multiIf(
                source_name = 'products', JSONExtractString(payload, 'sku'),
                source_name = 'categories', JSONExtractString(payload, 'category_code'),
                source_name = 'suppliers', JSONExtractString(payload, 'supplier_code'),
                source_name = 'warehouses', JSONExtractString(payload, 'warehouse_code'), '')),
            tuple('receipt_item_id', ifNull(toString(JSONExtract(payload, 'receipt_item_id', 'Nullable(Int64)')), '')),
            tuple('shipment_item_id', ifNull(toString(JSONExtract(payload, 'shipment_item_id', 'Nullable(Int64)')), '')),
            tuple('transfer_item_id', ifNull(toString(JSONExtract(payload, 'transfer_item_id', 'Nullable(Int64)')), ''))
        ] AS key
        WHERE batch_id = {batch_id:UUID} AND key.2 != ''
        GROUP BY source_name, key.1, key.2
        HAVING count() > 1
    """, parameters={"batch_id": str(batch_id)}).result_rows
    return {tuple(row) for row in rows}


def _reject(code, message):
    raise ValueError(code, message)


def _required(data, field):
    value = data.get(field)
    if value is None or (isinstance(value, str) and not value.strip()):
        _reject("MISSING_VALUE", f"Не заполнено поле {field}.")
    return value


def _text(data, field):
    value = _required(data, field)
    if not isinstance(value, str):
        _reject("INVALID_VALUE", f"Поле {field} должно быть строкой.")
    return value


def _identifier(data, field):
    value = _required(data, field)
    if type(value) is not int or not -(2**63) <= value < 2**63:
        _reject("BROKEN_REFERENCE", f"Поле {field} не содержит допустимый Int64.")
    return value


def _reference(data, found_field, expected_id):
    if type(data.get(found_field)) is not int or data[found_field] != expected_id:
        _reject("BROKEN_REFERENCE", f"Поле {found_field} не подтверждает связь с ID {expected_id}.")


def _date(data, field):
    value = _required(data, field)
    try:
        parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
        if not isinstance(parsed, datetime) or parsed.tzinfo is None:
            raise ValueError
        # DateTime64(6) в установленном ClickHouse 26.11 покрывает диапазон datetime Python.
        return parsed.astimezone(UTC)
    except (ValueError, OverflowError):
        _reject("INVALID_DATE", f"Поле {field} должно содержать корректную дату с часовым поясом.")


def _amount(data, field, scale, *, positive=False):
    value = _required(data, field)
    try:
        if type(value) not in (int, str, Decimal):
            raise InvalidOperation
        number = Decimal(value)
        if (
            not number.is_finite() or number < 0 or (positive and number == 0)
            or number >= 10 ** (14 - scale)
            or number != number.quantize(Decimal(1).scaleb(-scale))
        ):
            raise InvalidOperation
    except InvalidOperation:
        _reject("INVALID_AMOUNT", f"Поле {field} не допускает это значение в Decimal(14,{scale}).")
    return number.quantize(Decimal(1).scaleb(-scale))


def _transform_reference(source_name, source_id, source_modified_at, data):
    table, id_field, code_field = REFERENCE_FIELDS[source_name]
    _reference(data, id_field, source_id)
    record = {id_field: source_id, code_field: _text(data, code_field), "name": _text(data, "name")}
    version = _date(data, "modified_at")
    if source_name == "products":
        _reference(data, "category_found_id", _identifier(data, "category_id"))
        for field in ("unit_of_measure", "category_code", "category_name"):
            record[field] = _text(data, field)
        version = max(version, _date(data, "category_modified_at"))
    if source_modified_at is None or _utc(source_modified_at) != version:
        _reject("INVALID_DATE", "Версия staging не совпадает с modified_at источника.")
    if table is None:
        return None, None
    return table, {**record, "source_modified_at": version}


def _transform_movement(source_id, data):
    _reference(data, "movement_id", source_id)
    kind = _text(data, "movement_type")
    if kind not in MOVEMENT_TYPES:
        _reject("IMPOSSIBLE_OPERATION", f"Неизвестный тип движения: {kind}.")
    product = _identifier(data, "product_id")
    _reference(data, "product_found_id", product)
    at = _date(data, "movement_at")
    quantity = _amount(data, "quantity", 3, positive=True)

    item_id = _identifier(data, f"{kind}_item_id")
    if any(data.get(f"{other}_item_id") is not None for other in MOVEMENT_TYPES if other != kind):
        _reject("IMPOSSIBLE_OPERATION", "Движение ссылается более чем на одну позицию.")
    _reference(data, f"{kind}_item_found_id", item_id)
    _reference(data, f"{kind}_found_id", _identifier(data, f"{kind}_id"))
    _reference(data, f"{kind}_product_id", product)
    if quantity != _amount(data, f"{kind}_quantity", 3, positive=True):
        _reject("BROKEN_REFERENCE", "Количество движения отличается от количества позиции.")
    if at != _date(data, f"{kind}_at"):
        _reject("INVALID_DATE", "Дата движения отличается от даты документа.")

    source = destination = supplier = price = None
    if kind == "receipt":
        if data.get("source_warehouse_id") is not None:
            _reject("IMPOSSIBLE_OPERATION", "У поступления указан склад источника.")
        destination = _identifier(data, "destination_warehouse_id")
        _reference(data, "receipt_warehouse_id", destination)
        supplier = _identifier(data, "receipt_supplier_id")
        _reference(data, "supplier_found_id", supplier)
        price = _amount(data, "unit_cost", 2)
    elif kind == "shipment":
        if data.get("destination_warehouse_id") is not None:
            _reject("IMPOSSIBLE_OPERATION", "У отгрузки указан склад назначения.")
        source = _identifier(data, "source_warehouse_id")
        _reference(data, "shipment_warehouse_id", source)
        price = _amount(data, "unit_price", 2)
    else:
        source = _identifier(data, "source_warehouse_id")
        destination = _identifier(data, "destination_warehouse_id")
        if source == destination:
            _reject("IMPOSSIBLE_OPERATION", "Склад источника совпадает со складом назначения.")
        _reference(data, "transfer_source_warehouse_id", source)
        _reference(data, "transfer_destination_warehouse_id", destination)

    if source is not None:
        _reference(data, "source_warehouse_found_id", source)
    if destination is not None:
        _reference(data, "destination_warehouse_found_id", destination)
    return "fact_stock_movement", {
        "movement_id": source_id, "movement_at": at, "movement_type": kind, "product_id": product,
        "source_warehouse_id": source, "destination_warehouse_id": destination, "supplier_id": supplier,
        "document_no": _text(data, f"{kind}_document_no"), "quantity": quantity, "unit_amount": price,
    }


def transform_staging_row(source_name, source_id, source_modified_at, payload, duplicates=()):
    """Проверяет одну строку и возвращает имя таблицы и типизированные поля."""
    try:
        data = json.loads(payload, parse_float=Decimal)
    except (ValueError, InvalidOperation, RecursionError):
        _reject("INVALID_VALUE", "Исходная строка не является корректным JSON.")
    if not isinstance(data, dict):
        _reject("INVALID_VALUE", "Исходная строка должна быть JSON-объектом.")
    source_id = _identifier({"source_id": source_id}, "source_id")
    keys = [("source_id", source_id)]
    if source_name in REFERENCE_FIELDS:
        keys.append(("business_code", data.get(REFERENCE_FIELDS[source_name][2])))
    elif source_name == "stock_movements":
        keys.extend((f"{kind}_item_id", data.get(f"{kind}_item_id")) for kind in MOVEMENT_TYPES)
    else:
        _reject("INVALID_VALUE", f"Неизвестный источник: {source_name}.")
    for field, value in keys:
        if type(value) in (int, str) and (source_name, field, str(value)) in duplicates:
            _reject("DUPLICATE", f"Значение {field} повторяется в порции.")
    if source_name == "stock_movements":
        return _transform_movement(source_id, data)
    return _transform_reference(source_name, source_id, source_modified_at, data)


def _opening_stock(ch, watermark):
    if watermark is None:
        return {}, None
    parameters = {"watermark": watermark}
    rows = ch.query("""
        SELECT warehouse_id, product_id, sum(delta)
        FROM (
            SELECT destination_warehouse_id AS warehouse_id, product_id, quantity AS delta
            FROM warehouse_dwh.fact_stock_movement
            WHERE movement_id <= {watermark:Int64} AND destination_warehouse_id IS NOT NULL
            UNION ALL
            SELECT source_warehouse_id AS warehouse_id, product_id, -quantity AS delta
            FROM warehouse_dwh.fact_stock_movement
            WHERE movement_id <= {watermark:Int64} AND source_warehouse_id IS NOT NULL
        )
        GROUP BY warehouse_id, product_id
    """, parameters=parameters).result_rows
    last = ch.query("""
        SELECT movement_at, movement_id
        FROM warehouse_dwh.fact_stock_movement
        WHERE movement_id <= {watermark:Int64}
        ORDER BY movement_at DESC, movement_id DESC
        LIMIT 1
    """, parameters=parameters).result_rows
    return {(warehouse, product): quantity for warehouse, product, quantity in rows}, (
        (_utc(last[0][0]), last[0][1]) if last else None
    )


def _apply_movement(stock, fact, watermark, last_key):
    key = fact["movement_at"], fact["movement_id"]
    if watermark is not None and fact["movement_id"] <= watermark:
        _reject("DUPLICATE", "Движение находится в уже подтверждённом диапазоне.")
    if last_key is not None and key < last_key:
        _reject("INVALID_DATE", "Движение нарушает хронологический порядок истории.")
    source, destination = fact["source_warehouse_id"], fact["destination_warehouse_id"]
    product, quantity = fact["product_id"], fact["quantity"]
    if source is not None:
        remaining = stock.get((source, product), Decimal(0)) - quantity
        if remaining < 0:
            _reject("IMPOSSIBLE_OPERATION", "Недостаточно остатка на складе источника.")
        stock[source, product] = remaining
    if destination is not None:
        stock[destination, product] = stock.get((destination, product), Decimal(0)) + quantity
    return key


def validate_staging_batch(extraction):
    """Проверяет всю извлечённую порцию без вставки аналитических строк."""
    batch_id = extraction["batch_id"]
    mode, started_at = extraction["mode"], extraction["started_at"]
    bounds, sample = extraction["bounds"], extraction["sample"]
    watermark = bounds.get("movement_id_from") if mode == "incremental" else None
    rows_read = rows_rejected = 0
    # Запись карантина использует другой HTTP-сеанс, пока открыт поток чтения.
    with closing(get_ch_client()) as reader, closing(get_ch_client()) as writer:
        state = reader.query("""
            SELECT status, mode FROM warehouse_dwh.etl_runs FINAL WHERE batch_id = {batch_id:UUID}
        """, parameters={"batch_id": str(batch_id)}).result_rows
        if not state or tuple(state[0]) != ("running", mode):
            raise ValueError("Проверять можно только существующий запуск в состоянии running.")
        try:
            duplicates = _duplicate_keys(reader, batch_id)
            stock, last_key = _opening_stock(reader, watermark)
            for rows in read_staging_batches(reader, batch_id):
                rejected = []
                for source_name, source_id, modified_at, payload in rows:
                    rows_read += 1
                    try:
                        table, record = transform_staging_row(source_name, source_id, modified_at, payload, duplicates)
                        if table == "fact_stock_movement":
                            last_key = _apply_movement(stock, record, watermark, last_key)
                    except ValueError as error:
                        if len(error.args) != 2:
                            raise
                        code, message = error.args
                        rejected.append((batch_id, source_name, source_id, datetime.now(UTC), code, message, payload))
                if rejected:
                    writer.insert("warehouse_dwh.etl_quarantine", rejected, column_names=QUARANTINE_COLUMNS)
                    rows_rejected += len(rejected)
            if rows_read != extraction["rows_read"]:
                raise RuntimeError("Число строк staging не совпадает с результатом извлечения.")
        except Exception as error:
            try:
                write_extract_run(
                    writer, batch_id, mode, started_at, {} if sample else bounds,
                    rows_read=rows_read, rows_rejected=rows_rejected,
                    error_message=f"{type(error).__name__}: {error}"[:1_000],
                )
            except Exception as log_error:
                error.add_note(f"Не удалось записать отказ в etl_runs: {type(log_error).__name__}")
            raise
        if rows_rejected:
            write_extract_run(
                writer, batch_id, mode, started_at, {} if sample else bounds,
                rows_read=rows_read, rows_rejected=rows_rejected,
                error_message="Порция не прошла проверку качества.",
            )

    return {
        "batch_id": batch_id, "rows_read": rows_read, "rows_rejected": rows_rejected,
        "valid": rows_rejected == 0, "ready_for_load": rows_rejected == 0 and not sample,
    }


DWH_COLUMNS = {
    "dim_product": (
        "product_id", "sku", "name", "unit_of_measure", "category_code", "category_name", "source_modified_at",
    ),
    "dim_supplier": ("supplier_id", "supplier_code", "name", "source_modified_at"),
    "dim_warehouse": ("warehouse_id", "warehouse_code", "name", "source_modified_at"),
    "fact_stock_movement": (
        "movement_id", "movement_at", "movement_type", "product_id", "source_warehouse_id",
        "destination_warehouse_id", "supplier_id", "document_no", "quantity", "unit_amount",
    ),
}
FACT_TABLE = "fact_stock_movement"
PENDING_INSERT = "pending-insert:"


def _read_dwh_rows(ch, table, ids, *, keys_only=False):
    if not ids:
        return {}
    columns = DWH_COLUMNS[table]
    selected = columns[:1] if keys_only else columns
    final = "" if table == FACT_TABLE else " FINAL"
    rows = ch.query(f"""
        SELECT {", ".join(selected)}
        FROM warehouse_dwh.{table}{final}
        WHERE {columns[0]} IN {{ids:Array(Int64)}}
    """, parameters={"ids": sorted(ids)}).result_rows
    result = {}
    for row in rows:
        if row[0] in result:
            raise RuntimeError(f"В {table} есть дубли под ID {row[0]}.")
        result[row[0]] = {
            key: _utc(value) if isinstance(value, datetime) else value
            for key, value in zip(selected, row, strict=True)
        }
    return result


def _missing_dwh_rows(table, records, current):
    id_field = DWH_COLUMNS[table][0]
    missing = []
    for record in records:
        row_id = record[id_field]
        stored = current.get(row_id)
        if stored is None:
            missing.append(record)
        elif record == stored:
            continue
        elif table == FACT_TABLE:
            raise RuntimeError(f"Конфликт movement_id={row_id}: факт с таким ID содержит другие данные.")
        elif record["source_modified_at"] > stored["source_modified_at"]:
            missing.append(record)
        elif record["source_modified_at"] == stored["source_modified_at"]:
            raise RuntimeError(f"Конфликт {table}, ID {row_id}: значения отличаются при одинаковой версии.")
    return missing


def _check_fact_dimensions(ch, records):
    required_ids = {
        "dim_product": {row["product_id"] for row in records},
        "dim_supplier": {row["supplier_id"] for row in records if row["supplier_id"] is not None},
        "dim_warehouse": {
            row[field]
            for row in records
            for field in ("source_warehouse_id", "destination_warehouse_id")
            if row[field] is not None
        },
    }
    for table, ids in required_ids.items():
        absent = ids - _read_dwh_rows(ch, table, ids, keys_only=True).keys()
        if absent:
            raise RuntimeError(f"В {table} отсутствуют ID для фактов: {sorted(absent)[:10]}.")


def _server_uptime(ch, session_id=None):
    settings = {"session_id": session_id} if session_id is not None else None
    return ch.query("SELECT uptime()", settings=settings).result_rows[0][0]


def _insert_finished(ch, query_id, uptime_before):
    # Меньшее время работы гарантирует, что это уже другой запуск сервера.
    if _server_uptime(ch) < uptime_before:
        return True
    parameters = {"query_id": query_id}
    active = ch.query(
        "SELECT count() FROM system.processes WHERE query_id = {query_id:String}",
        parameters=parameters,
    ).result_rows[0][0]
    if active:
        return False
    logs_available = ch.query("""
        SELECT count() FROM system.tables WHERE database = 'system' AND name = 'query_log'
    """).result_rows[0][0]
    if not logs_available:
        return False
    return bool(ch.query("""
        SELECT count() FROM system.query_log
        WHERE query_id = {query_id:String}
          AND type IN ('QueryFinish', 'ExceptionBeforeStart', 'ExceptionWhileProcessing')
    """, parameters=parameters).result_rows[0][0])


def _check_previous_inserts(ch):
    pending = ch.query("""
        SELECT error_message
        FROM warehouse_dwh.etl_runs FINAL
        WHERE status IN ('running', 'failed')
          AND startsWith(ifNull(error_message, ''), {prefix:String})
          AND started_at >= coalesce(
              (SELECT maxOrNull(finished_at) FROM warehouse_dwh.etl_runs FINAL WHERE status = 'success'),
              toDateTime64('1970-01-01 00:00:00', 6, 'UTC'))
    """, parameters={"prefix": PENDING_INSERT}).result_rows
    for (message,) in pending:
        _, query_id, uptime_before = message.splitlines()[0].split()
        if not _insert_finished(ch, query_id, int(uptime_before)):
            raise RuntimeError(
                f"Не подтверждено завершение вставки {query_id}. "
                "Проверьте запрос на сервере. Если журнала запросов нет, "
                "после штатного перезапуска ClickHouse сразу повторите ETL."
            )


def _dwh_insert(ch, table, rows, query_id):
    def encode(value):
        if isinstance(value, datetime):
            return _utc(value).replace(tzinfo=None).isoformat(sep=" ", timespec="microseconds")
        return _json_value(value)

    # Драйвер не переотправляет SQL-запись через command при обрыве HTTP.
    body = "\n".join(json.dumps(row, default=encode, ensure_ascii=False) for row in rows).encode("utf-8")
    ch.command(
        f"INSERT INTO warehouse_dwh.{table} ({', '.join(DWH_COLUMNS[table])}) FORMAT JSONEachRow",
        data=body, settings={
            "query_id": query_id, "session_id": query_id, "session_check": 1,
            "async_insert": 0, "wait_end_of_query": 1,
        },
    )


def _write_load_state(ch, extraction, status, rows_loaded, error_message=None):
    values = (
        extraction["batch_id"], 1 if status == "running" else 2,
        extraction["mode"], extraction["started_at"],
        None if status == "running" else datetime.now(UTC), status,
        extraction["rows_read"], rows_loaded, 0, error_message,
        *(extraction["bounds"].get(name) for name in BOUND_COLUMNS),
    )
    ch.insert("warehouse_dwh.etl_runs", [values], column_names=RUN_COLUMNS)


def _load_validated_batch(extraction, validation):
    if (
        extraction["sample"] or not validation["ready_for_load"] or not validation["valid"]
        or validation["rows_rejected"] or validation["batch_id"] != extraction["batch_id"]
        or validation["rows_read"] != extraction["rows_read"]
    ):
        raise ValueError("Для загрузки нужна полная проверенная порция текущего извлечения.")

    batch_id = extraction["batch_id"]
    rows_loaded = rows_seen = 0
    pending_note = None
    with closing(get_ch_client()) as reader, closing(get_ch_client()) as writer:
        def flush(table, rows):
            nonlocal rows_loaded, pending_note
            if not rows:
                return
            if table == FACT_TABLE:
                _check_fact_dimensions(writer, rows)
            id_column = DWH_COLUMNS[table][0]
            ids = {row[id_column] for row in rows}
            missing = _missing_dwh_rows(table, rows, _read_dwh_rows(writer, table, ids))
            if not missing:
                return

            query_id = f"warehouse-etl-{uuid4()}"
            # Запрос вставки потребует тот же сеанс: после перезапуска он не начнётся.
            uptime_before = _server_uptime(writer, query_id)
            note = f"{PENDING_INSERT} {query_id} {uptime_before}"
            # Запись остаётся в журнале даже при остановке процесса во время вставки.
            _write_load_state(writer, extraction, "running", rows_loaded, note)
            pending_note = note
            try:
                _dwh_insert(writer, table, missing, query_id)
            except Exception as insert_error:
                try:
                    if _insert_finished(writer, query_id, uptime_before):
                        after = _read_dwh_rows(writer, table, {row[id_column] for row in missing})
                        rows_loaded += sum(after.get(row[id_column]) == row for row in missing)
                        pending_note = None
                except Exception as check_error:
                    insert_error.add_note(f"Не удалось проверить исход вставки: {type(check_error).__name__}")
                raise
            rows_loaded += len(missing)
            pending_note = None
            if _missing_dwh_rows(table, rows, _read_dwh_rows(writer, table, ids)):
                raise RuntimeError(f"После вставки в {table} отсутствуют ожидаемые записи.")

        buffers = {table: [] for table in DWH_COLUMNS}
        facts_started = False
        try:
            for batch in read_staging_batches(reader, batch_id):
                for source_name, source_id, modified_at, payload in batch:
                    rows_seen += 1
                    table, record = transform_staging_row(source_name, source_id, modified_at, payload)
                    if table is None:
                        continue
                    if table == FACT_TABLE and not facts_started:
                        for dim in ("dim_product", "dim_supplier", "dim_warehouse"):
                            flush(dim, buffers[dim])
                            buffers[dim].clear()
                        facts_started = True
                    buffers[table].append(record)
                    if len(buffers[table]) == BATCH_SIZE:
                        flush(table, buffers[table])
                        buffers[table].clear()
            if rows_seen != extraction["rows_read"]:
                raise RuntimeError("Число прочитанных строк изменилось после проверки staging.")
            for table, rows in buffers.items():
                flush(table, rows)
        except Exception as error:
            message = f"{type(error).__name__}: {error}"
            if pending_note:
                message = f"{pending_note}\nЧисло вставленных строк последнего пакета не подтверждено. {message}"
            try:
                _write_load_state(writer, extraction, "failed", rows_loaded, message[:1_000])
            except Exception as log_error:
                error.add_note(f"Не удалось записать отказ в etl_runs: {type(log_error).__name__}")
            raise

        # Не перезаписываем возможный success при потере ответа на запись журнала.
        try:
            _write_load_state(writer, extraction, "success", rows_loaded)
        except Exception as error:
            raise RuntimeError(
                f"Не получено подтверждение записи success для {batch_id}. "
                "Перед повтором проверьте состояние этого запуска в etl_runs FINAL."
            ) from error
    return {"batch_id": batch_id, "status": "success", "rows_read": rows_seen, "rows_loaded": rows_loaded}


def run_etl(mode):
    if mode not in ("initial", "incremental"):
        raise ValueError("Режим ETL должен быть initial или incremental.")
    with closing(get_ch_client()) as ch:
        try:
            _check_previous_inserts(ch)
        except Exception as error:
            write_extract_run(ch, uuid4(), mode, datetime.now(UTC), {}, error_message=str(error)[:1_000])
            raise
    extraction = extract_to_staging(mode)
    validation = validate_staging_batch(extraction)
    if not validation["valid"]:
        return {**validation, "status": "failed", "rows_loaded": 0}
    return _load_validated_batch(extraction, validation)


def run_quarantine_demo():
    """Демонстрирует шесть групп ошибок без извлечения из OLTP и загрузки DWH."""
    batch_id = uuid4()
    started_at = datetime.now(UTC)
    mode = "initial"  # Для пробной порции журнал использует существующий режим.
    categories = [
        {
            "source_id": category_id,
            "source_modified_at": started_at,
            "category_id": category_id,
            "category_code": code,
            "name": name,
            "modified_at": started_at,
        }
        for category_id, code, name in (
            (-1, "DQ-DEMO-MISSING", None),
            (-2, "DQ-DEMO-DUPLICATE", "Первая категория"),
            (-3, "DQ-DEMO-DUPLICATE", "Вторая категория"),
        )
    ]
    transfer = {
        "source_modified_at": started_at,
        "movement_type": "transfer",
        "movement_at": started_at,
        "product_id": 1,
        "product_found_id": 1,
        "quantity": "1.000",
        "transfer_id": 1,
        "transfer_found_id": 1,
        "transfer_product_id": 1,
        "transfer_quantity": "1.000",
        "transfer_at": started_at,
        "transfer_document_no": "DQ-DEMO-TRANSFER",
        "source_warehouse_id": 1,
        "source_warehouse_found_id": 1,
        "transfer_source_warehouse_id": 1,
        "destination_warehouse_id": 2,
        "destination_warehouse_found_id": 2,
        "transfer_destination_warehouse_id": 2,
    }
    movements = [
        {
            **transfer,
            "source_id": movement_id,
            "movement_id": movement_id,
            "transfer_item_id": movement_id,
            "transfer_item_found_id": movement_id,
            **changes,
        }
        for movement_id, changes in (
            (-4, {"quantity": "0", "transfer_quantity": "0"}),
            (-5, {"movement_at": "invalid-date"}),
            (-6, {"product_found_id": None}),
            (-7, {
                "destination_warehouse_id": 1,
                "destination_warehouse_found_id": 1,
                "transfer_destination_warehouse_id": 1,
            }),
        )
    ]
    expected_errors = {
        "MISSING_VALUE": 1,
        "INVALID_AMOUNT": 1,
        "INVALID_DATE": 1,
        "BROKEN_REFERENCE": 1,
        "DUPLICATE": 2,
        "IMPOSSIBLE_OPERATION": 1,
    }
    rows_read = len(categories) + len(movements)
    with closing(get_ch_client()) as ch:
        write_extract_run(ch, batch_id, mode, started_at, {})
        write_staging_batch(ch, batch_id, "categories", categories, 1)
        write_staging_batch(ch, batch_id, "stock_movements", movements, len(categories) + 1)

        validation = validate_staging_batch({
            "batch_id": batch_id, "mode": mode, "started_at": started_at,
            "bounds": {}, "rows_read": rows_read, "sample": True,
        })
        errors = dict(ch.query("""
            SELECT error_code, count()
            FROM warehouse_dwh.etl_quarantine
            WHERE batch_id = {batch_id:UUID}
            GROUP BY error_code
        """, parameters={"batch_id": str(batch_id)}).result_rows)
    if validation["rows_rejected"] != rows_read or errors != expected_errors:
        raise RuntimeError(f"Группы ошибок карантина для {batch_id} не совпали с ожидаемыми: {errors}.")
    return {
        "batch_id": str(batch_id),
        "status": "failed",
        "rows_read": validation["rows_read"],
        "rows_loaded": 0,
        "rows_rejected": validation["rows_rejected"],
    }


def main():
    parser = argparse.ArgumentParser(description="Загрузка складских данных в ClickHouse.")
    parser.add_argument("--mode", choices=("initial", "incremental", "quarantine-demo"), required=True)
    args = parser.parse_args()
    try:
        if args.mode == "quarantine-demo":
            print(run_quarantine_demo())
            return 0
        result = run_etl(args.mode)
    except Exception as error:
        print(f"ETL завершился ошибкой: {error}", file=sys.stderr)
        return 1
    print(result)
    return 0 if result["status"] == "success" else 1


if __name__ == "__main__":
    raise SystemExit(main())
