import logging
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

# DDL-файлы лежат рядом с этим DAG в подпапке ddl/
DDL_PATH = Path(__file__).parent / "ddl"


@dag(
    schedule_interval=None,          # запуск вручную
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint5", "init", "ddl"],
    is_paused_upon_creation=False,
)
def sprint5_init_ddl_dag():
    @task()
    def apply_ddl():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        if not DDL_PATH.exists():
            log.error(f"DDL path not found: {DDL_PATH}")
            return

        files = sorted(DDL_PATH.glob("*.sql"))
        if not files:
            log.warning(f"No .sql files found in {DDL_PATH}")
            return

        log.info(f"Found {len(files)} DDL files in {DDL_PATH}")

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                for sql_file in files:
                    content = sql_file.read_text(encoding="utf-8")
                    statements = [s.strip() for s in content.split(";") if s.strip()]
                    log.info(f"Applying {sql_file.name} ({len(statements)} statements)")
                    for stmt in statements:
                        cur.execute(stmt)

        log.info("All DDL applied successfully")

    apply_ddl()


sprint5_init_ddl_dag = sprint5_init_ddl_dag()