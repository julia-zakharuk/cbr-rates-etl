# cbr-rates-etl

Daily ETL pipeline: Bank of Russia (CBR) exchange rates API → Airflow → PostgreSQL (`raw` → `mart`).
Dockerized, idempotent, with date backfill, retries and data quality checks.

## What it does

Every day Airflow downloads the official CBR exchange rates, stores them as received in a `raw` table, checks their quality and rebuilds a `mart` table with one rate per currency for every calendar day.

```mermaid
flowchart LR
    CBR[CBR XML API] --> L[load_raw_rates]
    L --> RAW[(raw.cbr_rates)]
    L --> Q[check_quality]
    Q --> M[build_mart]
    RAW --> M
    M --> MART[(mart.daily_rates)]
```

| Task | What it does |
|---|---|
| `load_raw_rates` | Requests the rates for the run date from the CBR API and upserts them into `raw.cbr_rates`. Retries 3 times with a 5-minute pause on failure. |
| `check_quality` | Runs SQL checks on the loaded date: at least 30 currencies, USD/EUR/CNY present, all values positive, unit rate consistent with value / nominal. Any violation fails the task. |
| `build_mart` | Rebuilds `mart.daily_rates` in a single transaction. Runs only if the quality checks passed. |

Design notes:

- **Idempotent load.** `raw.cbr_rates` has the primary key `(rate_date, char_code)` and the load uses `INSERT ... ON CONFLICT DO UPDATE`, so re-running a date never creates duplicates.
- **Backfill.** The DAG runs `@daily` with `catchup=True`: when enabled, Airflow creates one run per missed date since `start_date`.
- **Effective date vs. requested date.** For weekends and holidays the CBR API returns the rates that were set earlier and reports their original date in the response. `raw` keeps the data exactly as the source gives it (the date means "the rates are effective from this date"). `mart` fills the calendar gaps with the latest known rate and keeps the original date in `source_rate_date`.
- **Decimals, not floats.** Rates are parsed into `Decimal` and stored as `numeric`; the API's decimal comma and scientific notation are handled in the client.

Example from `mart.daily_rates` (USD): 28 November 2026 was a Saturday, and the rates set for it also applied to Sunday and Monday.

| calendar_date | source_rate_date | unit_rate |
|---|---|---|
| 2026-11-27 | 2026-11-27 | 82.126500 |
| 2026-11-28 | 2026-11-28 | 82.273200 |
| 2026-11-29 | 2026-11-28 | 82.273200 |
| 2026-11-30 | 2026-11-28 | 82.273200 |
| 2026-12-01 | 2026-12-01 | 82.369200 |

## Tech stack

Python 3, Apache Airflow 3.3.1, PostgreSQL 16, Docker Compose, `requests`.

## Project structure

```
.
├── dags/cbr_rates_daily.py          # Airflow DAG
├── src/cbr_client.py                # CBR API client (can also be run on its own)
├── sql/01_init_warehouse.sql        # schemas and tables of the warehouse
├── sql/02_build_mart.sql            # mart rebuild query
├── docker-compose.yaml              # official Airflow compose file
├── docker-compose.override.yaml     # warehouse database and Airflow connection
├── .env.example                     # required environment variables
└── requirements.txt
```

## Run locally

Requirements: Docker with the Compose plugin, `openssl`.

```bash
git clone https://github.com/julia-zakharuk/cbr-rates-etl.git
cd cbr-rates-etl

# 1. Create .env with generated secrets
cp .env.example .env
sed -i "s|^AIRFLOW_UID=.*|AIRFLOW_UID=$(id -u)|" .env
sed -i "s|^FERNET_KEY=.*|FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')|" .env
sed -i "s|^WAREHOUSE_PASSWORD=.*|WAREHOUSE_PASSWORD=$(openssl rand -hex 12)|" .env

# 2. Initialise Airflow and start everything
docker compose up airflow-init
docker compose up -d

# 3. Create the warehouse schemas and tables (once)
docker compose exec -T warehouse psql -v ON_ERROR_STOP=1 -U dwh -d cbr_dwh < sql/01_init_warehouse.sql
```

Open http://localhost:8080 (login `airflow`, password `airflow`; local development only) and switch on the `cbr_rates_daily` DAG. Airflow will backfill the dates since `start_date` and then run daily.

Check the result:

```bash
docker compose exec warehouse psql -U dwh -d cbr_dwh -c \
  "SELECT calendar_date, source_rate_date, unit_rate FROM mart.daily_rates WHERE char_code = 'USD' ORDER BY calendar_date;"
```

The warehouse is also available from the host on port 5433 (user, password and database name are in `.env`).

Stop with `docker compose stop`. `docker compose down -v` also deletes all stored data.

## Limitations and ideas

- Only two layers (`raw` → `mart`): cleaning happens in the Python client, so a separate staging layer would add nothing yet. It would make sense once there is a second data source.
- The warehouse schema is created by a manual command; mounting the SQL into the database container's init directory would automate it.
- The mart is rebuilt completely on every run, which is fine for this data volume; an incremental update would be the next step for larger data.
- The official Airflow compose file (Celery executor) is heavier than needed for a single daily DAG.
- No alerting on failed runs yet.