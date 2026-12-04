"""DAG: load daily CBR exchange rates into the warehouse and rebuild the mart."""

import logging
from datetime import datetime, timezone
from pathlib import Path

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, get_current_context, task

from cbr_client import fetch_rates

log = logging.getLogger(__name__)

SQL_DIR = Path("/opt/airflow/sql")

# Re-running the load for the same date overwrites rows instead of duplicating them
UPSERT_SQL = """
    INSERT INTO raw.cbr_rates
        (rate_date, char_code, num_code, name, nominal, value, unit_rate)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (rate_date, char_code) DO UPDATE SET
        num_code  = EXCLUDED.num_code,
        name      = EXCLUDED.name,
        nominal   = EXCLUDED.nominal,
        value     = EXCLUDED.value,
        unit_rate = EXCLUDED.unit_rate,
        loaded_at = now()
"""


@dag(
    dag_id="cbr_rates_daily",
    schedule="@daily",
    start_date=datetime(2026, 11, 25),
    catchup=True,
    max_active_runs=1,
    tags=["cbr", "etl"],
)
def cbr_rates_daily():
    @task
    def load_raw_rates() -> int:
        context = get_current_context()
        run_date = (context.get("logical_date") or datetime.now(timezone.utc)).date()

        rates = fetch_rates(run_date)
        log.info("Fetched %s rates for %s", len(rates), rates[0].rate_date)

        rows = [
            (r.rate_date, r.char_code, r.num_code, r.name, r.nominal, r.value, r.unit_rate)
            for r in rates
        ]
        hook = PostgresHook(postgres_conn_id="warehouse_db")
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.executemany(UPSERT_SQL, rows)

        log.info("Upserted %s rows into raw.cbr_rates", len(rows))
        return len(rows)

    @task
    def build_mart() -> None:
        sql = (SQL_DIR / "02_build_mart.sql").read_text()
        # Both statements run in one transaction, so the mart is never left half-built
        PostgresHook(postgres_conn_id="warehouse_db").run(sql)
        log.info("Rebuilt mart.daily_rates")

    load_raw_rates() >> build_mart()


cbr_rates_daily()