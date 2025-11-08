# Agentic Real-Time Pipeline (Binance → Kafka → Spark → MonkDB → Superset)

One-command, self-healing streaming pipeline with an OpenHands-first auto-fix loop.

## Run

```bash
cp .env.example .env
make up
```

Services:
- Airflow: http://localhost:8080
- Superset: http://localhost:8088
- MailHog: http://localhost:8025

## Failure Injection

```bash
make inject-failure
```

This restarts the Spark container to simulate a failure. Airflow's failure callback opens a GitHub issue and dispatches the `openhands.yml` workflow (requires GITHUB_* env and OpenHands secrets in repo).

## MonkDB Non-Postgres Mode Note

This repo defaults to `MONKDB_MODE=dev`, which writes an **append-only star schema** to DuckDB (file: `/data/star_schema/monk_dev.duckdb`) to ensure everything runs locally without external dependencies.

To use a real MonkDB:
- Set `MONKDB_MODE=native` and configure `MONKDB_HTTP_URL` (and `MONKDB_HTTP_API_KEY` if needed). The Spark job will send `CREATE TABLE IF NOT EXISTS` and `INSERT` statements over HTTP.
- If MonkDB exposes a PostgreSQL-compatible endpoint, set `MONKDB_MODE=postgres` and configure `MONKDB_JDBC_URL`, `MONKDB_USER`, `MONKDB_PASSWORD`.

All writes are **append-only** and idempotent at the dimension level.

## Verification Checklist

- Kafka topic `${KAFKA_TOPIC}` receives messages (Benthos logs show successful sends).
- Spark streaming job starts and creates `monk_dev.duckdb` with tables: `DIM_SYMBOL`, `DIM_EXCHANGE`, `DIM_TIME`, `FACT_TRADE`, `FACT_ANOMALY`.
- Superset at http://localhost:8088 is healthy (basic init is performed).

If a failure occurs:
- A GitHub Issue is created with logs and `ops/failure_context.json` summary.
- `OpenHands Auto-Fix` workflow runs and opens a PR (when secrets are configured).
- After merge, re-run the DAG from Airflow to verify green run and record memory (see `ops/root_cause_agent.py`).

## Directory Tree

Open `REPO_TREE.txt`.
