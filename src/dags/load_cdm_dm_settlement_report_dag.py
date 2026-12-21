import logging

import pendulum
from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)


@dag(
    schedule_interval="0/15 * * * *",
    start_date=pendulum.datetime(2022, 5, 5, tz="UTC"),
    catchup=False,
    tags=["sprint5", "cdm", "dm_settlement_report"],
    is_paused_upon_creation=False,
)
def sprint5_cdm_dm_settlement_report():
    @task()
    def load_dm_settlement_report():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO cdm.dm_settlement_report (
                        restaurant_id,
                        restaurant_name,
                        settlement_date,
                        orders_count,
                        orders_total_sum,
                        orders_bonus_payment_sum,
                        orders_bonus_granted_sum,
                        order_processing_fee,
                        restaurant_reward_sum
                    )
                    SELECT
                        r.restaurant_id,
                        r.restaurant_name,
                        t.date AS settlement_date,
                        COUNT(DISTINCT o.id) AS orders_count,
                        SUM(f.total_sum) AS orders_total_sum,
                        SUM(f.bonus_payment) AS orders_bonus_payment_sum,
                        SUM(f.bonus_grant) AS orders_bonus_granted_sum,
                        ROUND(SUM(f.total_sum) * 0.25, 2) AS order_processing_fee,
                        ROUND(
                            SUM(f.total_sum)
                            - SUM(f.total_sum) * 0.25
                            - SUM(f.bonus_payment),
                            2
                        ) AS restaurant_reward_sum
                    FROM dds.fct_product_sales AS f
                    JOIN dds.dm_orders AS o
                        ON f.order_id = o.id
                    JOIN dds.dm_restaurants AS r
                        ON o.restaurant_id = r.id
                    JOIN dds.dm_timestamps AS t
                        ON o.timestamp_id = t.id
                    WHERE o.order_status = 'CLOSED'
                    GROUP BY
                        r.restaurant_id,
                        r.restaurant_name,
                        t.date
                    ON CONFLICT (restaurant_id, settlement_date) DO UPDATE
                    SET
                        restaurant_name = EXCLUDED.restaurant_name,
                        orders_count = EXCLUDED.orders_count,
                        orders_total_sum = EXCLUDED.orders_total_sum,
                        orders_bonus_payment_sum = EXCLUDED.orders_bonus_payment_sum,
                        orders_bonus_granted_sum = EXCLUDED.orders_bonus_granted_sum,
                        order_processing_fee = EXCLUDED.order_processing_fee,
                        restaurant_reward_sum = EXCLUDED.restaurant_reward_sum
                    """
                )

                updated = cur.rowcount

        log.info(f"CDM dm_settlement_report upserted rows: {updated}")

    @task()
    def load_dm_courier_ledger():
        pg_hook = PostgresHook(postgres_conn_id="PG_WAREHOUSE_CONNECTION")

        with pg_hook.get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    WITH order_totals AS (
                        SELECT
                            order_id,
                            SUM(total_sum) AS order_total_sum
                        FROM dds.fct_product_sales
                        GROUP BY order_id
                    ),
                    base AS (
                        SELECT
                            c.courier_id,
                            c.courier_name,
                            t.year AS settlement_year,
                            t.month AS settlement_month,
                            o.id AS order_id,
                            COALESCE(ot.order_total_sum, 0) AS order_total_sum,
                            d.rate,
                            d.tip_sum
                        FROM dds.fct_deliveries d
                        JOIN dds.dm_orders o ON d.order_id = o.id
                        JOIN dds.dm_couriers c ON d.courier_id = c.id
                        JOIN dds.dm_timestamps t ON o.timestamp_id = t.id
                        LEFT JOIN order_totals ot ON ot.order_id = o.id
                        WHERE o.order_status = 'CLOSED'
                    ),
                    avg_rates AS (
                        SELECT
                            courier_id,
                            settlement_year,
                            settlement_month,
                            ROUND(AVG(rate)::numeric, 2) AS rate_avg
                        FROM base
                        GROUP BY courier_id, settlement_year, settlement_month
                    ),
                    order_payouts AS (
                        SELECT
                            b.courier_id,
                            b.courier_name,
                            b.settlement_year,
                            b.settlement_month,
                            b.order_id,
                            b.order_total_sum,
                            b.tip_sum,
                            a.rate_avg,
                            CASE
                                WHEN a.rate_avg < 4 THEN GREATEST(b.order_total_sum * 0.05, 100)
                                WHEN a.rate_avg < 4.5 THEN GREATEST(b.order_total_sum * 0.07, 150)
                                WHEN a.rate_avg < 4.9 THEN GREATEST(b.order_total_sum * 0.08, 175)
                                ELSE GREATEST(b.order_total_sum * 0.10, 200)
                            END AS courier_order_payout
                        FROM base b
                        JOIN avg_rates a
                          ON b.courier_id = a.courier_id
                         AND b.settlement_year = a.settlement_year
                         AND b.settlement_month = a.settlement_month
                    ),
                    final AS (
                        SELECT
                            courier_id,
                            MAX(courier_name) AS courier_name,
                            settlement_year,
                            settlement_month,
                            COUNT(DISTINCT order_id) AS orders_count,
                            ROUND(SUM(order_total_sum), 2) AS orders_total_sum,
                            MAX(rate_avg) AS rate_avg,
                            ROUND(SUM(order_total_sum) * 0.25, 2) AS order_processing_fee,
                            ROUND(SUM(courier_order_payout), 2) AS courier_order_sum,
                            ROUND(SUM(tip_sum), 2) AS courier_tips_sum,
                            ROUND(SUM(courier_order_payout) + SUM(tip_sum) * 0.95, 2) AS courier_reward_sum
                        FROM order_payouts
                        GROUP BY courier_id, settlement_year, settlement_month
                    )
                    INSERT INTO cdm.dm_courier_ledger (
                        courier_id,
                        courier_name,
                        settlement_year,
                        settlement_month,
                        orders_count,
                        orders_total_sum,
                        rate_avg,
                        order_processing_fee,
                        courier_order_sum,
                        courier_tips_sum,
                        courier_reward_sum
                    )
                    SELECT
                        courier_id,
                        courier_name,
                        settlement_year,
                        settlement_month,
                        orders_count,
                        orders_total_sum,
                        rate_avg,
                        order_processing_fee,
                        courier_order_sum,
                        courier_tips_sum,
                        courier_reward_sum
                    FROM final
                    ON CONFLICT (courier_id, settlement_year, settlement_month) DO UPDATE
                    SET
                        courier_name = EXCLUDED.courier_name,
                        orders_count = EXCLUDED.orders_count,
                        orders_total_sum = EXCLUDED.orders_total_sum,
                        rate_avg = EXCLUDED.rate_avg,
                        order_processing_fee = EXCLUDED.order_processing_fee,
                        courier_order_sum = EXCLUDED.courier_order_sum,
                        courier_tips_sum = EXCLUDED.courier_tips_sum,
                        courier_reward_sum = EXCLUDED.courier_reward_sum
                    """
                )
                log.info(f"CDM dm_courier_ledger upserted, rowcount={cur.rowcount}")

    load_settlement = load_dm_settlement_report()
    load_courier_ledger = load_dm_courier_ledger()

    load_settlement >> load_courier_ledger

sprint5_cdm_dm_settlement_report_dag = sprint5_cdm_dm_settlement_report()