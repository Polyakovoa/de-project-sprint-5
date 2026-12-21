import json
import logging
from datetime import datetime

import pendulum
from airflow.decorators import dag, task
from airflow.models.variable import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from bson import json_util
from psycopg2.extras import execute_values

from lib import ConnectionBuilder, MongoConnect

log = logging.getLogger(__name__)

WORKFLOW_KEY = "ordersystem_users"


def parse_update_ts(value):
    """Приводит update_ts из MongoDB (datetime или str) к datetime."""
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


@dag(
    schedule_interval="0/15 * * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint5", "stg", "origin", "users"],
    is_paused_upon_creation=False,
)
def sprint5_stg_order_system_users():
    dwh_pg_connect = ConnectionBuilder.pg_conn("PG_WAREHOUSE_CONNECTION")

    cert_path = Variable.get("MONGO_DB_CERTIFICATE_PATH")
    db_user = Variable.get("MONGO_DB_USER")
    db_pw = Variable.get("MONGO_DB_PASSWORD")
    rs = Variable.get("MONGO_DB_REPLICA_SET")
    db = Variable.get("MONGO_DB_DATABASE_NAME")
    host = Variable.get("MONGO_DB_HOST")

    @task()
    def load_users():
        mongo_connect = MongoConnect(cert_path, db_user, db_pw, host, rs, db, db)
        collection = mongo_connect.client().get_collection("users")

        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        # 1. Читаем курсор из srv_wf_settings
        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT workflow_settings
                    FROM stg.srv_wf_settings
                    WHERE workflow_key = %s
                    """,
                    (WORKFLOW_KEY,),
                )
                row = cur.fetchone()

        last_update_ts = None
        if row and row[0]:
            settings = row[0]
            if isinstance(settings, str):
                settings = json.loads(settings)
            if settings.get("last_update_ts"):
                last_update_ts = parse_update_ts(settings["last_update_ts"])

        # 2. Фильтр по update_ts (в MongoDB передаём datetime)
        filter_doc = {}
        if last_update_ts:
            filter_doc = {"update_ts": {"$gt": last_update_ts}}

        docs = list(
            collection.find(
                filter=filter_doc,
                sort=[("update_ts", 1)],
                limit=1000,
            )
        )

        if not docs:
            log.info("No new users to load")
            return

        # 3. Готовим записи для вставки
        records = []
        for doc in docs:
            object_id = str(doc["_id"])
            update_ts = parse_update_ts(doc["update_ts"])
            object_value = json_util.dumps(doc)
            records.append((object_id, object_value, update_ts))

        last_ts = parse_update_ts(docs[-1]["update_ts"])

        # 4. В одной транзакции: вставка данных + обновление курсора
        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO stg.ordersystem_users (object_id, object_value, update_ts)
                    VALUES %s
                    ON CONFLICT (object_id) DO UPDATE
                    SET object_value = EXCLUDED.object_value,
                        update_ts = EXCLUDED.update_ts
                    """,
                    records,
                )

                new_settings = json.dumps({"last_update_ts": last_ts.isoformat()})
                cur.execute(
                    """
                    INSERT INTO stg.srv_wf_settings (workflow_key, workflow_settings)
                    VALUES (%s, %s::jsonb)
                    ON CONFLICT (workflow_key) DO UPDATE
                    SET workflow_settings = EXCLUDED.workflow_settings
                    """,
                    (WORKFLOW_KEY, new_settings),
                )

        log.info(f"Loaded {len(records)} users")

    load_users_task = load_users()


sprint5_stg_order_system_users_dag = sprint5_stg_order_system_users()