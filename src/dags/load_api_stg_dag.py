import json
import logging
from datetime import datetime, timedelta

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.models.variable import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

PAGE_LIMIT = 50


def api_headers():
    return {
        "X-Nickname": Variable.get("API_NICKNAME"),
        "X-Cohort": Variable.get("API_COHORT"),
        "X-API-KEY": Variable.get("API_KEY"),
    }


def api_url(path):
    base = Variable.get("API_BASE_URL").rstrip("/")
    return f"{base}{path}"


def parse_ts(value):
    """Парсит строку 'YYYY-MM-DD HH:MM:SS.ffffff' в datetime."""
    if isinstance(value, datetime):
        return value
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(value, fmt)
        except ValueError:
            continue
    return None


@dag(
    schedule_interval="0/15 * * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint5", "stg", "api"],
    is_paused_upon_creation=False,
)
def sprint5_api_stg_dag():
    @task()
    def load_couriers():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")
        offset = 0
        loaded = 0

        while True:
            resp = requests.get(
                api_url("/couriers"),
                headers=api_headers(),
                params={
                    "sort_field": "_id",
                    "sort_direction": "asc",
                    "limit": PAGE_LIMIT,
                    "offset": offset,
                },
                timeout=30,
            )
            resp.raise_for_status()
            data = resp.json()
            if not data:
                break

            rows = [(item["_id"], json.dumps(item)) for item in data]

            with pg_hook.get_conn() as conn:
                with conn.cursor() as cur:
                    cur.executemany(
                        """
                        INSERT INTO stg.api_couriers (object_id, object_value)
                        VALUES (%s, %s::jsonb)
                        ON CONFLICT (object_id) DO UPDATE
                        SET object_value = EXCLUDED.object_value,
                            load_dttm = now()
                        """,
                        rows,
                    )

            loaded += len(data)
            offset += PAGE_LIMIT
            if len(data) < PAGE_LIMIT:
                break

        log.info(f"Couriers loaded: {loaded}")

    @task()
    def load_deliveries():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")
        now_utc = datetime.utcnow()
        date_from = (now_utc - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
        date_to = now_utc.strftime("%Y-%m-%d %H:%M:%S")

        offset = 0
        loaded = 0

        while True:
            resp = requests.get(
                api_url("/deliveries"),
                headers=api_headers(),
                params={
                    "from": date_from,
                    "to": date_to,
                    "sort_field": "date",
                    "sort_direction": "asc",
                    "limit": PAGE_LIMIT,
                    "offset": offset,
                },
                timeout=60,
            )
            resp.raise_for_status()
            data = resp.json()
            if not data:
                break

            rows = []
            for item in data:
                order_ts = parse_ts(item.get("order_ts"))
                delivery_ts = parse_ts(item.get("delivery_ts"))
                if order_ts is None or delivery_ts is None:
                    continue
                rows.append((
                    item["delivery_id"],
                    json.dumps(item),
                    order_ts,
                    delivery_ts,
                ))

            if rows:
                with pg_hook.get_conn() as conn:
                    with conn.cursor() as cur:
                        cur.executemany(
                            """
                            INSERT INTO stg.api_deliveries
                                (object_id, object_value, order_ts, delivery_ts)
                            VALUES (%s, %s::jsonb, %s, %s)
                            ON CONFLICT (object_id) DO UPDATE
                            SET object_value = EXCLUDED.object_value,
                                order_ts = EXCLUDED.order_ts,
                                delivery_ts = EXCLUDED.delivery_ts,
                                load_dttm = now()
                            """,
                            rows,
                        )

            loaded += len(data)
            offset += PAGE_LIMIT
            if len(data) < PAGE_LIMIT:
                break

        log.info(f"Deliveries loaded: {loaded} for {date_from}..{date_to}")

    load_couriers() >> load_deliveries()


sprint5_api_stg_dag = sprint5_api_stg_dag()