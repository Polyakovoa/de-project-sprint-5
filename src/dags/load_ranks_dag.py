import json
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values

WORKFLOW_KEY = 'bonus_system_events'


def load_ranks():
    source_hook = PostgresHook(postgres_conn_id='PG_ORIGIN_BONUS_SYSTEM_CONNECTION')
    records = source_hook.get_records(
        "SELECT id, name, bonus_percent, min_payment_threshold FROM ranks"
    )

    target_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    with target_hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM stg.bonussystem_ranks;")
            if records:
                execute_values(
                    cur,
                    """
                    INSERT INTO stg.bonussystem_ranks
                        (id, name, bonus_percent, min_payment_threshold)
                    VALUES %s
                    """,
                    records,
                )


def load_users():
    source_hook = PostgresHook(postgres_conn_id='PG_ORIGIN_BONUS_SYSTEM_CONNECTION')
    records = source_hook.get_records(
        "SELECT id, order_user_id FROM users"
    )

    target_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')
    with target_hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM stg.bonussystem_users;")
            if records:
                execute_values(
                    cur,
                    """
                    INSERT INTO stg.bonussystem_users (id, order_user_id)
                    VALUES %s
                    """,
                    records,
                )


def load_events():
    source_hook = PostgresHook(postgres_conn_id='PG_ORIGIN_BONUS_SYSTEM_CONNECTION')
    target_hook = PostgresHook(postgres_conn_id='PG_WAREHOUSE_CONNECTION')

    with target_hook.get_conn() as conn:
        # 1. Читаем текущий курсор из srv_wf_settings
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

        last_id = 0
        if row and row[0]:
            settings = row[0]
            if isinstance(settings, str):
                settings = json.loads(settings)
            last_id = int(settings.get('last_id', 0))

        # 2. Читаем новые записи из outbox источника
        with source_hook.get_conn() as src_conn:
            with src_conn.cursor() as src_cur:
                src_cur.execute(
                    """
                    SELECT id, event_ts, event_type, event_value
                    FROM outbox
                    WHERE id > %s
                    ORDER BY id
                    """,
                    (last_id,),
                )
                new_rows = src_cur.fetchall()

        # 3. В одной транзакции: вставляем данные и сохраняем курсор
        with conn.cursor() as cur:
            if new_rows:
                execute_values(
                    cur,
                    """
                    INSERT INTO stg.bonussystem_events
                        (id, event_ts, event_type, event_value)
                    VALUES %s
                    ON CONFLICT (id) DO NOTHING
                    """,
                    new_rows,
                )
                new_last_id = new_rows[-1][0]
            else:
                new_last_id = last_id

            new_settings = json.dumps({'last_id': new_last_id})

            if row:
                cur.execute(
                    """
                    UPDATE stg.srv_wf_settings
                    SET workflow_settings = %s::jsonb
                    WHERE workflow_key = %s
                    """,
                    (new_settings, WORKFLOW_KEY),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO stg.srv_wf_settings
                        (workflow_key, workflow_settings)
                    VALUES (%s, %s::jsonb)
                    """,
                    (WORKFLOW_KEY, new_settings),
                )
        # при выходе из `with conn` транзакция закоммитится,
        # при исключении — откатится


with DAG(
    dag_id='load_bonus_system_dag',
    start_date=datetime(2022, 5, 5),
    schedule_interval='0/15 * * * *',
    catchup=False,
    is_paused_upon_creation=False,
    tags=['sprint5', 'stg', 'origin'],
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=1),
    },
) as dag:
    load_ranks_task = PythonOperator(
        task_id='load_ranks',
        python_callable=load_ranks,
    )
    load_users_task = PythonOperator(
        task_id='load_users',
        python_callable=load_users,
    )
    load_events_task = PythonOperator(
        task_id='events_load',
        python_callable=load_events,
    )