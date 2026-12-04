"""DAG: load daily CBR exchange rates, check their quality, rebuild the mart."""

import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import chain, dag, get_current_context, task

from cbr_client import fetch_rates

log = logging.getLogger(__name__)

SQL_DIR = Path("/opt/airflow/sql")
WAREHOUSE_CONN_ID = "warehouse_db"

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

# Each query returns the number of violations for one rate date (0 means the check passed)
QUALITY_CHECKS = {
    "enough_currencies": """
        SELECT greatest(0, 30 - count(*))
        FROM raw.cbr_rates WHERE rate_date = %s::date
    """,
    "key_currencies_present": """
        SELECT 3 - count(*)
        FROM raw.cbr_rates
        WHERE rate_date = %s::date AND char_code IN ('USD', 'EUR', 'CNY')
    """,
    "positive_values": """
        SELECT count(*)
        FROM raw.cbr_rates
        WHERE rate_date = %s::date AND (value <= 0 OR unit_rate <= 0 OR nominal <= 0)
    """,
    "unit_rate_matches_value": """
        SELECT count(*)
        FROM raw.cbr_rates
        WHERE rate_date = %s::date
          AND abs(unit_rate - value / nominal) > 0.0001 * unit_rate
    """,
}


@dag(
    dag_id="cbr_rates_daily",
    schedule="@daily",
    start_date=datetime(2026, 11, 25),
    catchup=True,
    max_active_runs=1,
    tags=["cbr", "etl"],
)
def cbr_rates_daily():
    # Retries only where a transient failure is possible: the request to the CBR site
    @task(retries=3, retry_delay=timedelta(minutes=5))
    def load_raw_rates() -> dict:
        context = get_current_context()
        run_date = (context.get("logical_date") or datetime.now(timezone.utc)).date()

        rates = fetch_rates(run_date)
        log.info("Fetched %s rates for %s", len(rates), rates[0].rate_date)

        rows = [
            (r.rate_date, r.char_code, r.num_code, r.name, r.nominal, r.value, r.unit_rate)
            for r in rates
        ]
        hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.executemany(UPSERT_SQL, rows)

        log.info("Upserted %s rows into raw.cbr_rates", len(rows))
        # The effective date of the rates can differ from the requested one
        return {"rate_date": rates[0].rate_date.isoformat(), "rows": len(rows)}

    # No retries: repeating a failed check cannot fix the data
    @task(retries=0)
    def check_quality(load_result: Any) -> None:  # an XComArg at parse time, a dict at run time
        rate_date = load_result["rate_date"]
        hook = PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID)

        failed = []
        for name, sql in QUALITY_CHECKS.items():
            violations = hook.get_first(sql, parameters=(rate_date,))[0]
            log.info("Check %s: %s violation(s)", name, violations)
            if violations:
                failed.append(f"{name} ({violations})")

        if failed:
            raise ValueError(f"Data quality checks failed for {rate_date}: {', '.join(failed)}")
        log.info("All %s checks passed for %s", len(QUALITY_CHECKS), rate_date)

    @task
    def build_mart() -> None:
        sql = (SQL_DIR / "02_build_mart.sql").read_text()
        # Both statements run in one transaction, so the mart is never left half-built
        PostgresHook(postgres_conn_id=WAREHOUSE_CONN_ID).run(sql)
        log.info("Rebuilt mart.daily_rates")

    chain(check_quality(load_raw_rates()), build_mart())


cbr_rates_daily()