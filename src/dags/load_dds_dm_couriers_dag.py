import json
import logging

import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)


@dag(
    schedule_interval="0/15 * * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint5", "dds", "dm_couriers"],
    is_paused_upon_creation=False,
)
def sprint5_dds_dm_couriers():
    @task()
    def load_dm_couriers():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT object_id, object_value FROM stg.api_couriers")
                rows = cur.fetchall()

                if not rows:
                    log.info("No couriers in STG")
                    return

                records = []
                for object_id, obj_val in rows:
                    doc = json.loads(obj_val) if isinstance(obj_val, str) else obj_val
                    courier_id = doc.get("_id") or object_id
                    courier_name = doc.get("name")
                    if courier_id and courier_name:
                        records.append((courier_id, courier_name))

                cur.executemany(
                    """
                    INSERT INTO dds.dm_couriers (courier_id, courier_name)
                    VALUES (%s, %s)
                    ON CONFLICT (courier_id) DO UPDATE
                    SET courier_name = EXCLUDED.courier_name
                    """,
                    records,
                )

                log.info(f"Couriers upserted: {len(records)}")

    load_dm_couriers()


sprint5_dds_dm_couriers_dag = sprint5_dds_dm_couriers()