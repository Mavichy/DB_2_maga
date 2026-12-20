import argparse
import random
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from time import perf_counter

from src.db import get_pg_connection
from src.operations import create_receipt, create_shipment, create_transfer


CATEGORIES = (
    ("Канцелярия", ("Блокнот", "Степлер", "Папка для бумаг")),
    ("Электроника", ("Клавиатура", "Компьютерная мышь", "Веб-камера")),
    ("Инструменты", ("Молоток", "Отвёртка", "Рулетка")),
    ("Освещение", ("Настольная лампа", "Фонарь", "Светильник")),
    ("Кухонные принадлежности", ("Сковорода", "Лопатка", "Разделочная доска")),
    ("Уборочный инвентарь", ("Щётка", "Швабра", "Совок")),
    ("Садовый инвентарь", ("Лейка", "Секатор", "Грабли")),
    ("Спорт", ("Эспандер", "Скакалка", "Гантель")),
    ("Текстиль", ("Полотенце", "Плед", "Скатерть")),
    ("Упаковка", ("Картонная коробка", "Пакет для отправки", "Почтовый конверт")),
)

SUPPLIERS = (
    "Альфа Снабжение", "Балтика Опт", "Вектор Поставка", "Гамма Торг",
    "Дельта Комплект", "Енисей Снаб", "Жемчуг Опт", "Заречье Торг",
    "Искра Поставка", "Каскад Снабжение", "Ладога Комплект", "Маяк Опт",
    "Нева Поставка", "Орион Торг", "Парус Снабжение", "Рубин Комплект",
    "Север Опт", "Тайга Поставка", "Урал Снаб", "Форвард Торг",
)

WAREHOUSES = ("Центральный склад", "Северный склад", "Южный склад")
PRODUCT_COUNT = 500
HISTORY_START = datetime(2024, 1, 1, tzinfo=UTC)
HISTORY_END = datetime(2025, 12, 31, 23, 59, 59, tzinfo=UTC)
DEFAULT_MOVEMENTS = 500_000
DEFAULT_INCREMENTAL_MOVEMENTS = 1_000
INCREMENTAL_PRODUCTS = 10


def generate_reference_data(seed: int = 42) -> bool:
    """Заполняет пустые справочники и возвращает True при вставке."""
    rng = random.Random(seed)
    categories = [
        (f"CAT-{number:03d}", name, product_names)
        for number, (name, product_names) in enumerate(CATEGORIES, start=1)
    ]

    with get_pg_connection() as conn, conn.cursor() as cursor:
        # Блокировка исключает одновременную запись между проверкой и вставкой.
        cursor.execute("""
            LOCK TABLE categories, products, suppliers, warehouses
            IN SHARE ROW EXCLUSIVE MODE
        """)
        cursor.execute("""
            SELECT EXISTS (SELECT 1 FROM categories)
                OR EXISTS (SELECT 1 FROM products)
                OR EXISTS (SELECT 1 FROM suppliers)
                OR EXISTS (SELECT 1 FROM warehouses)
        """)
        if cursor.fetchone()[0]:
            return False

        cursor.executemany(
            "INSERT INTO categories (category_code, name) VALUES (%s, %s)",
            [(code, name) for code, name, _ in categories],
        )
        cursor.execute("SELECT category_code, category_id FROM categories")
        category_ids = dict(cursor.fetchall())

        products = []
        for number in range(1, PRODUCT_COUNT + 1):
            code, _, product_names = rng.choice(categories)
            name = f"{rng.choice(product_names)}, модель {number:04d}"
            products.append((category_ids[code], f"SKU-{number:04d}", name, "шт"))

        cursor.executemany(
            """
            INSERT INTO products (category_id, sku, name, unit_of_measure)
            VALUES (%s, %s, %s, %s)
            """,
            products,
        )
        cursor.executemany(
            "INSERT INTO suppliers (supplier_code, name) VALUES (%s, %s)",
            [(f"SUP-{number:03d}", name) for number, name in enumerate(SUPPLIERS, start=1)],
        )
        cursor.executemany(
            "INSERT INTO warehouses (warehouse_code, name) VALUES (%s, %s)",
            [(f"WH-{number:03d}", name) for number, name in enumerate(WAREHOUSES, start=1)],
        )

    return True


def read_movement_counts(conn) -> dict[str, int]:
    return dict(conn.execute("""
        SELECT movement_type, count(*)
        FROM stock_movements
        GROUP BY movement_type
    """).fetchall())


def verify_history(conn, expected_counts: dict[str, int], previous_counts: dict[str, int]) -> None:
    """Сверяет прирост движений и остатки перед фиксацией или откатом."""
    actual_counts = read_movement_counts(conn)
    added_counts = {
        kind: actual_counts.get(kind, 0) - previous_counts.get(kind, 0)
        for kind in actual_counts.keys() | previous_counts.keys()
    }
    mismatches, negatives = conn.execute("""
        WITH signed_movements AS (
            SELECT destination_warehouse_id AS warehouse_id, product_id, quantity AS delta
            FROM stock_movements
            WHERE destination_warehouse_id IS NOT NULL
            UNION ALL
            SELECT source_warehouse_id, product_id, -quantity
            FROM stock_movements
            WHERE source_warehouse_id IS NOT NULL
        ), movement_totals AS (
            SELECT warehouse_id, product_id, sum(delta) AS quantity
            FROM signed_movements
            GROUP BY warehouse_id, product_id
        )
        SELECT count(*) FILTER (WHERE coalesce(b.quantity, 0) <> coalesce(m.quantity, 0)),
               count(*) FILTER (WHERE b.quantity < 0)
        FROM stock_balances b
        FULL JOIN movement_totals m USING (warehouse_id, product_id)
    """).fetchone()

    actual_total = sum(added_counts.values())
    expected_total = sum(expected_counts.values())
    print(
        f"Проверка PostgreSQL — движений {actual_total}/{expected_total}, "
        f"расхождений остатков {mismatches}, отрицательных остатков {negatives}.",
        flush=True,
    )
    if actual_total != expected_total or any(
        added_counts.get(kind, 0) != count for kind, count in expected_counts.items()
    ) or mismatches or negatives:
        raise RuntimeError("Проверка истории не пройдена. Будет выполнен откат всей генерации.")


def update_incremental_products(conn, rng: random.Random, product_ids: list[int], prefix: str) -> list[int]:
    """Меняет названия существующих товаров и возвращает ID добавленных."""
    if len(product_ids) < INCREMENTAL_PRODUCTS:
        raise ValueError(f"Нужно минимум {INCREMENTAL_PRODUCTS} существующих товаров.")

    categories = conn.execute(
        "SELECT category_id, name FROM categories ORDER BY category_code"
    ).fetchall()
    # modified_at выставляет триггер products_set_modified_at.
    for product_id in rng.sample(product_ids, INCREMENTAL_PRODUCTS):
        conn.execute(
            "UPDATE products SET name = name || %s WHERE product_id = %s",
            (f" (ред. {prefix})", product_id),
        )

    new_product_ids = []
    for number in range(1, INCREMENTAL_PRODUCTS + 1):
        category_id, category_name = rng.choice(categories)
        sku = f"{prefix}-SKU-{number:02d}"
        product_id = conn.execute(
            """
            INSERT INTO products (category_id, sku, name, unit_of_measure)
            VALUES (%s, %s, %s, %s)
            RETURNING product_id
            """,
            (category_id, sku, f"{category_name}, модель {sku}", "шт"),
        ).fetchone()[0]
        new_product_ids.append(product_id)
    return new_product_ids


def generate_initial_history(seed: int, movements: int, dry_run: bool = False) -> None:
    generate_history(seed, movements, dry_run)


def generate_history(seed: int, movements: int, dry_run: bool = False, *, incremental: bool = False) -> None:
    """Создаёт первичную или инкрементальную историю в одной транзакции."""
    if movements <= 0:
        raise ValueError("Количество движений должно быть больше нуля.")
    if incremental and movements < INCREMENTAL_PRODUCTS:
        raise ValueError(f"Для участия всех новых товаров нужно минимум {INCREMENTAL_PRODUCTS} движений.")

    started = perf_counter()
    rng = random.Random(seed)
    movement_counts = {"receipt": 0, "shipment": 0, "transfer": 0}
    documents = 0
    generated = 0
    progress_step = max(1, movements // 10)
    next_progress = progress_step
    history_start, history_end = HISTORY_START, HISTORY_END
    document_prefix = "INIT"
    previous_counts = {}

    with get_pg_connection() as conn, conn.transaction(force_rollback=dry_run):
        # Другие операции не меняют исходную историю и остатки до конца загрузки.
        conn.execute("""
            LOCK TABLE receipts, shipments, stock_transfers,
                       receipt_items, shipment_items, transfer_items,
                       stock_movements, stock_balances
            IN SHARE ROW EXCLUSIVE MODE NOWAIT
        """)
        if incremental:
            conn.execute("LOCK TABLE products IN SHARE ROW EXCLUSIVE MODE NOWAIT")
            previous_counts = read_movement_counts(conn)
            if not previous_counts:
                raise ValueError("Для инкрементальной генерации сначала сохраните первичную историю.")
            last_movement_at = conn.execute("SELECT max(movement_at) FROM stock_movements").fetchone()[0]
            history_start = last_movement_at.astimezone(UTC) + timedelta(seconds=1)
            history_end = history_start + timedelta(days=30) - timedelta(seconds=1)
            document_prefix = f"INC-{sum(previous_counts.values()):09d}"
        elif conn.execute("""
            SELECT EXISTS (SELECT 1 FROM receipts)
                OR EXISTS (SELECT 1 FROM shipments)
                OR EXISTS (SELECT 1 FROM stock_transfers)
                OR EXISTS (SELECT 1 FROM receipt_items)
                OR EXISTS (SELECT 1 FROM shipment_items)
                OR EXISTS (SELECT 1 FROM transfer_items)
                OR EXISTS (SELECT 1 FROM stock_movements)
                OR EXISTS (SELECT 1 FROM stock_balances)
        """).fetchone()[0]:
            print("Складские операции или остатки уже существуют. Генерация истории пропущена.")
            return

        product_ids = [row[0] for row in conn.execute(
            "SELECT product_id FROM products ORDER BY sku"
        ).fetchall()]
        supplier_ids = [row[0] for row in conn.execute(
            "SELECT supplier_id FROM suppliers ORDER BY supplier_code"
        ).fetchall()]
        warehouse_ids = [row[0] for row in conn.execute(
            "SELECT warehouse_id FROM warehouses ORDER BY warehouse_code"
        ).fetchall()]
        if not (product_ids and supplier_ids and warehouse_ids):
            raise ValueError("Для истории нужны товары, поставщики и склады. Запустите --mode reference.")

        # По каждому складу храним только товары с положительным остатком.
        balances: dict[int, dict[int, int | Decimal]] = {warehouse: {} for warehouse in warehouse_ids}
        new_product_ids = []
        if incremental:
            for warehouse, product, quantity in conn.execute("""
                SELECT b.warehouse_id, b.product_id, b.quantity
                FROM stock_balances b
                JOIN warehouses w USING (warehouse_id)
                JOIN products p USING (product_id)
                WHERE b.quantity > 0
                ORDER BY w.warehouse_code, p.sku
            """).fetchall():
                balances[warehouse][product] = quantity
            new_product_ids = update_incremental_products(conn, rng, product_ids, document_prefix)
            product_ids.extend(new_product_ids)
            print(f"Справочник — добавлено {len(new_product_ids)} товаров, изменено {INCREMENTAL_PRODUCTS}.")

        base_prices = {product: rng.randint(5_000, 1_500_000) for product in product_ids}
        span_seconds = int((history_end - history_start).total_seconds())
        mode_label = "Инкрементальная порция" if incremental else "Первичная история"
        print(f"{mode_label} — {movements} движений, seed={seed}, dry-run={dry_run}.", flush=True)

        while generated < movements:
            stocked_warehouses = [warehouse for warehouse in warehouse_ids if balances[warehouse]]
            first_new_receipt = bool(new_product_ids) and documents == 0
            if first_new_receipt or not stocked_warehouses:
                kind = "receipt"
            elif len(warehouse_ids) == 1:
                kind = rng.choices(("receipt", "shipment"), weights=(40, 45))[0]
            else:
                kind = rng.choices(("receipt", "shipment", "transfer"), weights=(40, 45, 15))[0]

            line_count = min(rng.randint(1, 10), movements - generated)
            if kind == "receipt":
                warehouse = rng.choice(warehouse_ids)
                candidates = product_ids
            else:
                warehouse = rng.choice(stocked_warehouses)
                candidates = list(balances[warehouse])
            if first_new_receipt:
                selected = new_product_ids
            else:
                selected = rng.sample(candidates, min(line_count, len(candidates)))

            offset = span_seconds * generated // max(1, movements - 1)
            if documents and generated + len(selected) == movements:
                offset = span_seconds
            operation_at = history_start + timedelta(seconds=offset)
            document_no = f"{document_prefix}-{documents + 1:09d}"
            items: list[dict[str, int | Decimal | str]] = []
            quantities = {}
            for product in selected:
                if kind == "receipt":
                    quantity = rng.randint(5, 35)
                else:
                    available = balances[warehouse][product]
                    quantity = rng.randint(1, min(25, int(available))) if available >= 1 else available
                quantities[product] = quantity
                item: dict[str, int | Decimal | str] = {"product_id": product, "quantity": quantity}
                if kind != "transfer":
                    # Базовая цена товара, рост до 4% за период и разброс ±2%.
                    drift = 4 * offset // span_seconds
                    price_cents = base_prices[product] * (100 + drift + rng.randint(-2, 2)) // 100
                    if kind == "receipt":
                        item["unit_cost"] = Decimal(price_cents).scaleb(-2)
                    else:
                        item["unit_price"] = Decimal(price_cents * 125 // 100).scaleb(-2)
                items.append(item)

            if kind == "receipt":
                create_receipt(
                    conn, document_no, rng.choice(supplier_ids), warehouse, operation_at, items,
                    use_savepoint=False,
                )
            elif kind == "shipment":
                create_shipment(conn, document_no, warehouse, operation_at, items, use_savepoint=False)
            else:
                destination = rng.choice([other for other in warehouse_ids if other != warehouse])
                create_transfer(
                    conn, document_no, warehouse, destination, operation_at, items,
                    use_savepoint=False,
                )

            # Меняем кеш только после того, как операция прошла в PostgreSQL.
            stock = balances[warehouse]
            for product, quantity in quantities.items():
                if kind == "receipt":
                    stock[product] = stock.get(product, 0) + quantity
                else:
                    remaining = stock[product] - quantity
                    if remaining:
                        stock[product] = remaining
                    else:
                        del stock[product]
                    if kind == "transfer":
                        target_stock = balances[destination]
                        target_stock[product] = target_stock.get(product, 0) + quantity

            generated += len(items)
            movement_counts[kind] += len(items)
            documents += 1
            if generated >= next_progress or generated == movements:
                print(f"Прогресс — {generated}/{movements} движений, {documents} документов.", flush=True)
                next_progress = (generated // progress_step + 1) * progress_step

        if generated != movements:
            raise RuntimeError(f"Ожидалось {movements} движений, сгенерировано {generated}.")
        verify_history(conn, movement_counts, previous_counts)

    status = "Выполнен откат (dry-run)" if dry_run else "Изменения сохранены"
    print(
        f"{status}. Документов {documents}, движений {generated} "
        f"(поступления {movement_counts['receipt']}, отгрузки {movement_counts['shipment']}, "
        f"перемещения {movement_counts['transfer']}). Время — {perf_counter() - started:.2f} с."
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Генерация справочников и истории склада.")
    parser.add_argument("--mode", choices=("reference", "initial", "incremental"), default="reference")
    parser.add_argument("--seed", type=int, default=42, help="Начальное значение случайных чисел (42 по умолчанию).")
    parser.add_argument("--movements", type=int, help="Число движений (initial: 500000, incremental: 1000).")
    parser.add_argument("--dry-run", action="store_true", help="Проверить и откатить изменения в initial или incremental.")
    args = parser.parse_args()

    if args.mode in ("initial", "incremental"):
        incremental = args.mode == "incremental"
        default_movements = DEFAULT_INCREMENTAL_MOVEMENTS if incremental else DEFAULT_MOVEMENTS
        movements = default_movements if args.movements is None else args.movements
        if movements <= 0:
            parser.error("--movements должен быть больше нуля.")
        if incremental and movements < INCREMENTAL_PRODUCTS:
            parser.error(f"Для incremental нужно минимум {INCREMENTAL_PRODUCTS} движений.")
        if incremental:
            generate_history(args.seed, movements, args.dry_run, incremental=True)
        else:
            generate_initial_history(args.seed, movements, args.dry_run)
        return
    if args.dry_run:
        parser.error("--dry-run доступен только в режимах initial и incremental.")

    if generate_reference_data(args.seed):
        print(
            f"Создано: {len(CATEGORIES)} категорий, {PRODUCT_COUNT} товаров, "
            f"{len(SUPPLIERS)} поставщиков и {len(WAREHOUSES)} склада."
        )
    else:
        print("Хотя бы один справочник уже содержит данные. Генерация пропущена.")


if __name__ == "__main__":
    main()
