import json
import logging
from datetime import datetime
from decimal import Decimal

import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values

from lib import ConnectionBuilder

log = logging.getLogger(__name__)

WORKFLOW_KEY_USERS = "dds_dm_users"
WORKFLOW_KEY_RESTAURANTS = "dds_dm_restaurants"
WORKFLOW_KEY_TIMESTAMPS = "dds_dm_timestamps"
WORKFLOW_KEY_PRODUCTS = "dds_dm_products"
ACTIVE_TO_INFINITY = "2099-12-31 00:00:00"
WORKFLOW_KEY_ORDERS = "dds_dm_orders"
WORKFLOW_KEY_FCT_PRODUCT_SALES = "dds_fct_product_sales"


def parse_update_ts(value):
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
            try:
                return datetime.strptime(value, fmt)
            except ValueError:
                continue
        return datetime.fromisoformat(value)
    return value


def parse_datetime(value):
    """Парсит дату из JSON: строка, datetime, {'$date': epoch_ms}, epoch_ms."""
    if isinstance(value, dict):
        if "$date" in value:
            value = value["$date"]
        if isinstance(value, dict) and "$numberLong" in value:
            value = int(value["$numberLong"])

    if isinstance(value, datetime):
        return value.replace(microsecond=0)

    if isinstance(value, (int, float)):
        return datetime.utcfromtimestamp(value // 1000)

    if isinstance(value, str):
        for fmt in (
            "%Y-%m-%d %H:%M:%S.%f",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%dT%H:%M:%S.%f",
            "%Y-%m-%dT%H:%M:%S",
        ):
            try:
                return datetime.strptime(value, fmt).replace(microsecond=0)
            except ValueError:
                continue
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).replace(microsecond=0)
        except ValueError:
            return None

    return None


def extract_mongo_id(doc, fallback):
    raw = doc.get("_id")
    if raw is None:
        return fallback
    if isinstance(raw, dict):
        return raw.get("$oid", fallback)
    return str(raw)


def extract_id(value):
    """Извлекает строковый id из значения: строка, {"$oid": ...}, {"$numberLong": ...}."""
    if isinstance(value, dict):
        if "$oid" in value:
            return str(value["$oid"])
        if "$numberLong" in value:
            return str(value["$numberLong"])
    return str(value)


def get_last_update_ts(cur, workflow_key):
    cur.execute(
        """
        SELECT workflow_settings
        FROM dds.srv_wf_settings
        WHERE workflow_key = %s
        """,
        (workflow_key,),
    )
    row = cur.fetchone()
    if row and row[0]:
        settings = row[0]
        if isinstance(settings, str):
            settings = json.loads(settings)
        if settings.get("last_update_ts"):
            return parse_update_ts(settings["last_update_ts"])
    return None


def save_last_update_ts(cur, workflow_key, last_ts):
    new_settings = json.dumps({"last_update_ts": last_ts.isoformat()})
    cur.execute(
        """
        INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
        VALUES (%s, %s::json)
        ON CONFLICT (workflow_key) DO UPDATE
        SET workflow_settings = EXCLUDED.workflow_settings
        """,
        (workflow_key, new_settings),
    )

def get_last_order_id(cur, workflow_key):
    cur.execute(
        "SELECT workflow_settings FROM dds.srv_wf_settings WHERE workflow_key = %s",
        (workflow_key,),
    )
    row = cur.fetchone()
    if row and row[0]:
        settings = row[0]
        if isinstance(settings, str):
            settings = json.loads(settings)
        return settings.get("last_order_id")
    return None


def save_last_order_id(cur, workflow_key, last_order_id):
    settings = json.dumps({"last_order_id": last_order_id})
    cur.execute(
        """
        INSERT INTO dds.srv_wf_settings (workflow_key, workflow_settings)
        VALUES (%s, %s::json)
        ON CONFLICT (workflow_key) DO UPDATE
        SET workflow_settings = EXCLUDED.workflow_settings
        """,
        (workflow_key, settings),
    )

@dag(
    schedule_interval="0/15 * * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint5", "dds"],
    is_paused_upon_creation=False,
)
def sprint5_dds_dm_users():
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    @task()
    def load_fct_deliveries():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT object_id, object_value, delivery_ts
                    FROM stg.api_deliveries
                """)
                deliveries = cur.fetchall()

                if not deliveries:
                    log.info("No deliveries in STG")
                    return

                inserted = 0
                skipped_order = 0
                skipped_courier = 0

                for object_id, obj_val, delivery_ts in deliveries:
                    doc = json.loads(obj_val) if isinstance(obj_val, str) else obj_val
                    order_key = doc.get("order_id")
                    courier_orig_id = doc.get("courier_id")
                    rate = doc.get("rate")
                    tip_sum = doc.get("tip_sum") or 0

                    if not order_key or not courier_orig_id:
                        continue

                    cur.execute(
                        "SELECT id FROM dds.dm_orders WHERE order_key = %s",
                        (order_key,),
                    )
                    order_row = cur.fetchone()
                    if not order_row:
                        skipped_order += 1
                        continue
                    order_id = order_row[0]

                    cur.execute(
                        "SELECT id FROM dds.dm_couriers WHERE courier_id = %s",
                        (courier_orig_id,),
                    )
                    courier_row = cur.fetchone()
                    if not courier_row:
                        skipped_courier += 1
                        continue
                    courier_id = courier_row[0]

                    cur.execute(
                        """
                        INSERT INTO dds.fct_deliveries
                            (order_id, courier_id, delivery_id, delivery_ts, rate, tip_sum)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (delivery_id) DO UPDATE
                        SET order_id = EXCLUDED.order_id,
                            courier_id = EXCLUDED.courier_id,
                            delivery_ts = EXCLUDED.delivery_ts,
                            rate = EXCLUDED.rate,
                            tip_sum = EXCLUDED.tip_sum
                        """,
                        (order_id, courier_id, object_id, delivery_ts, rate, tip_sum),
                    )
                    inserted += 1

                log.info(
                    f"Deliveries upserted: {inserted}, "
                    f"skipped_order={skipped_order}, skipped_courier={skipped_courier}"
                )

    @task()
    def update_dm_orders_courier():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE dds.dm_orders o
                    SET courier_id = c.id
                    FROM stg.api_deliveries d
                    JOIN dds.dm_couriers c
                        ON c.courier_id = d.object_value->>'courier_id'
                    WHERE o.order_key = d.object_value->>'order_id'
                      AND o.courier_id IS NULL
                """)
                updated = cur.rowcount
                log.info(f"Orders updated with courier_id: {updated}")

    @task()
    def load_dm_users():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                last_update_ts = get_last_update_ts(cur, WORKFLOW_KEY_USERS)

                if last_update_ts:
                    cur.execute(
                        """
                        SELECT object_id, object_value, update_ts
                        FROM stg.ordersystem_users
                        WHERE update_ts > %s
                        ORDER BY update_ts
                        """,
                        (last_update_ts,),
                    )
                else:
                    cur.execute(
                        """
                        SELECT object_id, object_value, update_ts
                        FROM stg.ordersystem_users
                        ORDER BY update_ts
                        """
                    )
                rows = cur.fetchall()

                if not rows:
                    log.info("No new users to load into dm_users")
                    return

                records = []
                for object_id, object_value, update_ts in rows:
                    doc = json.loads(object_value) if isinstance(object_value, str) else object_value
                    user_id = extract_mongo_id(doc, object_id)
                    user_name = doc.get("name")
                    user_login = doc.get("login")
                    records.append((user_id, user_name, user_login))

                dedup = {r[0]: r for r in records}
                records = list(dedup.values())
                last_ts = rows[-1][2]

                cur.execute("SELECT user_id FROM dds.dm_users")
                existing = {r[0] for r in cur.fetchall()}

                to_insert = [r for r in records if r[0] not in existing]
                to_update = [r for r in records if r[0] in existing]

                if to_insert:
                    execute_values(
                        cur,
                        "INSERT INTO dds.dm_users (user_id, user_name, user_login) VALUES %s",
                        to_insert,
                    )

                for user_id, user_name, user_login in to_update:
                    cur.execute(
                        """
                        UPDATE dds.dm_users
                        SET user_name = %s, user_login = %s
                        WHERE user_id = %s
                        """,
                        (user_name, user_login, user_id),
                    )

                save_last_update_ts(cur, WORKFLOW_KEY_USERS, last_ts)

        log.info(f"Users loaded: inserted={len(to_insert)}, updated={len(to_update)}")

    @task()
    def load_fct_product_sales():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                last_order_id = get_last_order_id(cur, WORKFLOW_KEY_FCT_PRODUCT_SALES) or 0

                # Бонусные операции: order_id -> {product_orig_id: (bonus_payment, bonus_grant)}
                cur.execute(
                    """
                    SELECT id, event_value
                    FROM stg.bonussystem_events
                    WHERE event_type = 'bonus_transaction'
                    ORDER BY id
                    """
                )
                bonus_map = {}
                for _ev_id, ev_val in cur.fetchall():
                    try:
                        ev = json.loads(ev_val) if isinstance(ev_val, str) else ev_val
                    except Exception:
                        continue
                    order_id = str(ev.get("order_id"))
                    if not order_id:
                        continue
                    pmap = {}
                    for pp in ev.get("product_payments") or []:
                        pid = extract_id(pp.get("product_id"))
                        if not pid:
                            continue
                        qty = int(pp.get("quantity", 0) or 0)
                        price = Decimal(str(pp.get("price", 0) or 0)).quantize(Decimal("0.00001"))
                        total_sum = Decimal(str(pp.get("product_cost", 0) or 0)).quantize(Decimal("0.00001"))
                        bp = Decimal(str(pp.get("bonus_payment", 0) or 0)).quantize(Decimal("0.00001"))
                        bg = Decimal(str(pp.get("bonus_grant", 0) or 0)).quantize(Decimal("0.00001"))
                        pmap[pid] = (qty, price, total_sum, bp, bg)
                    bonus_map[order_id] = pmap

                cur.execute(
                    """
                    SELECT id, order_key, restaurant_id
                    FROM dds.dm_orders
                    WHERE id > %s
                    AND order_status = 'CLOSED'
                    ORDER BY id
                    """,
                    (last_order_id,),
                )
                orders = cur.fetchall()
                if not orders:
                    log.info("No new orders for fct_product_sales")
                    return

                inserted = 0
                for order_id_sur, order_key, rest_id_sur in orders:
                    # идемпотентность: удаляем старые факты этого заказа
                    cur.execute(
                        "DELETE FROM dds.fct_product_sales WHERE order_id = %s",
                        (order_id_sur,),
                    )

                    bmap = bonus_map.get(order_key, {})
                    # если по заказу нет bonus_transaction — факты не создаём
                    if not bmap:
                        last_order_id = order_id_sur
                        continue

                    # В product_payments храним полный набор: quantity, price, bonus_payment, bonus_grant, product_cost
                    for prod_orig_id, (qty, price, total_sum, bp, bg) in bmap.items():
                        cur.execute(
                            """
                            SELECT id
                            FROM dds.dm_products
                            WHERE product_id = %s
                              AND restaurant_id = %s
                              AND active_to = '2099-12-31 00:00:00'
                            ORDER BY active_from DESC
                            LIMIT 1
                            """,
                            (prod_orig_id, rest_id_sur),
                        )
                        prod_row = cur.fetchone()
                        if not prod_row:
                            continue
                        product_id_sur = prod_row[0]

                        cur.execute(
                            """
                            INSERT INTO dds.fct_product_sales
                                (product_id, order_id, count, price, total_sum, bonus_payment, bonus_grant)
                            VALUES (%s, %s, %s, %s, %s, %s, %s)
                            """,
                            (product_id_sur, order_id_sur, qty, price, total_sum, bp, bg),
                        )
                        inserted += 1

                    last_order_id = order_id_sur

                save_last_order_id(cur, WORKFLOW_KEY_FCT_PRODUCT_SALES, last_order_id)

        log.info(f"Product sales loaded: {inserted}")

    @task()

    def load_dm_restaurants():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                last_update_ts = get_last_update_ts(cur, WORKFLOW_KEY_RESTAURANTS)

                if last_update_ts:
                    cur.execute(
                        """
                        SELECT object_id, object_value, update_ts
                        FROM stg.ordersystem_restaurants
                        WHERE update_ts > %s
                        ORDER BY update_ts
                        """,
                        (last_update_ts,),
                    )
                else:
                    cur.execute(
                        """
                        SELECT object_id, object_value, update_ts
                        FROM stg.ordersystem_restaurants
                        ORDER BY update_ts
                        """
                    )
                rows = cur.fetchall()

                if not rows:
                    log.info("No new restaurants to load into dm_restaurants")
                    return

                records = []
                for object_id, object_value, update_ts in rows:
                    doc = json.loads(object_value) if isinstance(object_value, str) else object_value
                    restaurant_id = extract_mongo_id(doc, object_id)
                    restaurant_name = doc.get("name")
                    ts = parse_update_ts(update_ts)
                    records.append((restaurant_id, restaurant_name, ts))

                dedup = {r[0]: r for r in records}
                records = list(dedup.values())
                last_ts = parse_update_ts(rows[-1][2])

                for restaurant_id, restaurant_name, ts in records:
                    cur.execute(
                        """
                        SELECT id, restaurant_name
                        FROM dds.dm_restaurants
                        WHERE restaurant_id = %s AND active_to = %s
                        """,
                        (restaurant_id, ACTIVE_TO_INFINITY),
                    )
                    active = cur.fetchone()

                    if active:
                        active_id, old_name = active
                        if old_name == restaurant_name:
                            continue
                        cur.execute(
                            "UPDATE dds.dm_restaurants SET active_to = %s WHERE id = %s",
                            (ts, active_id),
                        )

                    cur.execute(
                        """
                        INSERT INTO dds.dm_restaurants
                            (restaurant_id, restaurant_name, active_from, active_to)
                        VALUES (%s, %s, %s, %s)
                        """,
                        (restaurant_id, restaurant_name, ts, ACTIVE_TO_INFINITY),
                    )

                save_last_update_ts(cur, WORKFLOW_KEY_RESTAURANTS, last_ts)

        log.info(f"Restaurants loaded: {len(records)}")

    @task()
    def load_dm_timestamps():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                last_update_ts = get_last_update_ts(cur, WORKFLOW_KEY_TIMESTAMPS)

                if last_update_ts:
                    cur.execute(
                        """
                        SELECT object_value, update_ts
                        FROM stg.ordersystem_orders
                        WHERE update_ts > %s
                        ORDER BY update_ts
                        """,
                        (last_update_ts,),
                    )
                else:
                    cur.execute(
                        """
                        SELECT object_value, update_ts
                        FROM stg.ordersystem_orders
                        ORDER BY update_ts
                        """
                    )
                rows = cur.fetchall()

                if not rows:
                    log.info("No new orders for dm_timestamps")
                    return

                timestamps = set()
                skipped_status = 0
                skipped_date = 0

                for object_value, _update_ts in rows:
                    doc = json.loads(object_value) if isinstance(object_value, str) else object_value

                    final_status = doc.get("final_status")
                    if final_status is None:
                        statuses = doc.get("statuses") or []
                        if statuses:
                            final_status = statuses[-1].get("status")

                    if final_status not in ("CLOSED", "CANCELLED"):
                        skipped_status += 1
                        continue

                    date_val = doc.get("date")
                    if not date_val:
                        skipped_date += 1
                        continue

                    ts = parse_datetime(date_val)
                    if ts is None:
                        skipped_date += 1
                        continue

                    timestamps.add(ts)

                if timestamps:
                    records = [
                        (ts, ts.year, ts.month, ts.day, ts.time(), ts.date())
                        for ts in timestamps
                    ]
                    execute_values(
                        cur,
                        """
                        INSERT INTO dds.dm_timestamps (ts, year, month, day, time, date)
                        VALUES %s
                        ON CONFLICT (ts) DO NOTHING
                        """,
                        records,
                    )

                last_ts = rows[-1][1]
                save_last_update_ts(cur, WORKFLOW_KEY_TIMESTAMPS, last_ts)

        log.info(
            f"Timestamps processed: {len(timestamps)}, "
            f"skipped_by_status={skipped_status}, skipped_by_date={skipped_date}"
        )

    @task()
    def load_dm_products():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                last_update_ts = get_last_update_ts(cur, WORKFLOW_KEY_PRODUCTS)

                if last_update_ts:
                    cur.execute(
                        """
                        SELECT object_id, object_value, update_ts
                        FROM stg.ordersystem_restaurants
                        WHERE update_ts > %s
                        ORDER BY update_ts
                        """,
                        (last_update_ts,),
                    )
                else:
                    cur.execute(
                        """
                        SELECT object_id, object_value, update_ts
                        FROM stg.ordersystem_restaurants
                        ORDER BY update_ts
                        """
                    )
                rows = cur.fetchall()

                if not rows:
                    log.info("No new restaurants for dm_products")
                    return

                processed = 0

                for object_id, object_value, update_ts in rows:
                    doc = json.loads(object_value) if isinstance(object_value, str) else object_value
                    restaurant_orig_id = extract_mongo_id(doc, object_id)
                    ts = parse_update_ts(update_ts)

                    # Актуальная версия ресторана
                    cur.execute(
                        """
                        SELECT id
                        FROM dds.dm_restaurants
                        WHERE restaurant_id = %s AND active_to = %s
                        """,
                        (restaurant_orig_id, ACTIVE_TO_INFINITY),
                    )
                    rest_row = cur.fetchone()
                    if not rest_row:
                        continue
                    rest_id = rest_row[0]

                    menu = doc.get("menu") or doc.get("products") or []
                    for item in menu:
                        prod_raw = item.get("id") or item.get("_id")
                        if prod_raw is None:
                            continue
                        prod_id = extract_id(prod_raw)
                        name = item.get("name")
                        price_raw = item.get("price", 0)
                        try:
                            price = Decimal(str(price_raw)).quantize(Decimal("0.01"))
                        except Exception:
                            price = Decimal("0.00")

                        cur.execute(
                            """
                            SELECT id, product_name, product_price
                            FROM dds.dm_products
                            WHERE product_id = %s
                              AND restaurant_id = %s
                              AND active_to = %s
                            """,
                            (prod_id, rest_id, ACTIVE_TO_INFINITY),
                        )
                        existing = cur.fetchone()

                        if existing:
                            existing_id, old_name, old_price = existing
                            old_price_dec = Decimal(old_price).quantize(Decimal("0.01"))
                            if old_name == name and old_price_dec == price:
                                continue
                            cur.execute(
                                "UPDATE dds.dm_products SET active_to = %s WHERE id = %s",
                                (ts, existing_id),
                            )

                        cur.execute(
                            """
                            INSERT INTO dds.dm_products
                                (restaurant_id, product_id, product_name, product_price, active_from, active_to)
                            VALUES (%s, %s, %s, %s, %s, %s)
                            """,
                            (rest_id, prod_id, name, price, ts, ACTIVE_TO_INFINITY),
                        )
                        processed += 1

                last_ts = parse_update_ts(rows[-1][2])
                save_last_update_ts(cur, WORKFLOW_KEY_PRODUCTS, last_ts)

        log.info(f"Products processed: {processed}")

    @task()
    def load_dm_orders():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                last_update_ts = get_last_update_ts(cur, WORKFLOW_KEY_ORDERS)

                if last_update_ts:
                    cur.execute(
                        """
                        SELECT object_id, object_value, update_ts
                        FROM stg.ordersystem_orders
                        WHERE update_ts > %s
                        ORDER BY update_ts
                        """,
                        (last_update_ts,),
                    )
                else:
                    cur.execute(
                        """
                        SELECT object_id, object_value, update_ts
                        FROM stg.ordersystem_orders
                        ORDER BY update_ts
                        """
                    )
                rows = cur.fetchall()

                if not rows:
                    log.info("No new orders to load into dm_orders")
                    return

                inserted = 0
                updated = 0

                for object_id, object_value, _update_ts in rows:
                    doc = json.loads(object_value) if isinstance(object_value, str) else object_value

                    final_status = doc.get("final_status")
                    if final_status is None:
                        statuses = doc.get("statuses") or []
                        if statuses:
                            final_status = statuses[-1].get("status")

                    if final_status not in ("CLOSED", "CANCELLED"):
                        continue

                    order_key = extract_mongo_id(doc, object_id)
                    order_ts = parse_datetime(doc.get("date"))
                    if order_ts is None:
                        continue

                    # Идентификатор ресторана из MongoDB
                    rest_obj = doc.get("restaurant") or {}
                    rest_id_raw = rest_obj.get("id") if isinstance(rest_obj, dict) else None
                    rest_orig_id = extract_id(rest_id_raw) if rest_id_raw is not None else None
                    if not rest_orig_id:
                        continue

                    # Версия ресторана, актуальная на момент заказа
                    cur.execute(
                        """
                        SELECT id
                        FROM dds.dm_restaurants
                        WHERE restaurant_id = %s
                        AND active_to = '2099-12-31 00:00:00'
                        ORDER BY active_from DESC
                        LIMIT 1
                        """,
                        (rest_orig_id,),
                    )
                    rest_row = cur.fetchone()
                    if not rest_row:
                        continue
                    restaurant_id = rest_row[0]

                    # Пользователь
                    user_obj = doc.get("user") or {}
                    user_id_raw = user_obj.get("id") if isinstance(user_obj, dict) else None
                    user_orig_id = extract_id(user_id_raw) if user_id_raw is not None else None
                    if not user_orig_id:
                        continue

                    cur.execute(
                        "SELECT id FROM dds.dm_users WHERE user_id = %s LIMIT 1",
                        (user_orig_id,),
                    )
                    user_row = cur.fetchone()
                    if not user_row:
                        continue
                    user_id = user_row[0]

                    # Временная метка
                    cur.execute(
                        "SELECT id FROM dds.dm_timestamps WHERE ts = %s LIMIT 1",
                        (order_ts,),
                    )
                    ts_row = cur.fetchone()
                    if not ts_row:
                        continue
                    timestamp_id = ts_row[0]

                    # Проверяем, есть ли уже заказ
                    cur.execute(
                        "SELECT id, order_status FROM dds.dm_orders WHERE order_key = %s",
                        (order_key,),
                    )
                    existing = cur.fetchone()

                    if existing:
                        existing_id, existing_status = existing
                        if existing_status != final_status:
                            cur.execute(
                                """
                                UPDATE dds.dm_orders
                                SET order_status = %s,
                                    restaurant_id = %s,
                                    timestamp_id = %s,
                                    user_id = %s
                                WHERE id = %s
                                """,
                                (final_status, restaurant_id, timestamp_id, user_id, existing_id),
                            )
                            updated += 1
                    else:
                        cur.execute(
                            """
                            INSERT INTO dds.dm_orders
                                (order_key, order_status, restaurant_id, timestamp_id, user_id)
                            VALUES (%s, %s, %s, %s, %s)
                            """,
                            (order_key, final_status, restaurant_id, timestamp_id, user_id),
                        )
                        inserted += 1

                last_ts = rows[-1][2]
                save_last_update_ts(cur, WORKFLOW_KEY_ORDERS, last_ts)

        log.info(f"Orders loaded: inserted={inserted}, updated={updated}")

    users_task = load_dm_users()
    restaurants_task = load_dm_restaurants()
    timestamps_task = load_dm_timestamps()
    products_task = load_dm_products()
    orders_task = load_dm_orders()
    sales_task = load_fct_product_sales()
    deliveries_task = load_fct_deliveries()
    update_orders_courier_task = update_dm_orders_courier()

    users_task >> restaurants_task
    restaurants_task >> [timestamps_task, products_task]
    [users_task, restaurants_task, timestamps_task] >> orders_task
    [orders_task, products_task] >> sales_task
    orders_task >> deliveries_task >> update_orders_courier_task


sprint5_dds_dm_users_dag = sprint5_dds_dm_users()