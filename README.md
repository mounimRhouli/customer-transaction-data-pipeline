# Customer Transaction Data Pipeline

An end-to-end data engineering example that uses Apache Airflow, PySpark, Docker, and PostgreSQL to process customer transactions and generate analytics.

## What it does

Airflow runs a daily job that copies and validates a CSV input, stages it in PostgreSQL with PySpark, and atomically publishes transaction analytics. The input is synthetic; the amounts are illustrative and have no assigned currency.

```text
CSV snapshot -> Airflow task -> PySpark validation and aggregation -> PostgreSQL
                    |                                                    |
            input / refresh / verify                               dashboard + SQL
```

The tables are `transactions` (one row per transaction), `customer_metrics` (one row per customer), `category_metrics` (one row per category), and `daily_metrics` (one row per date). `pipeline_runs` records attempts, SHA-256 checksums, load modes, status and quality reports. A failed validation or publish leaves the previous published data intact. In the default snapshot mode, each successful run replaces the complete dataset, including removing IDs no longer present in the input. Incremental mode is also available as described below.

## Requirements

- Docker Desktop with the Linux container engine running and Docker Compose.
- Available local ports 8088 and 5433 (the Airflow port can be changed with `AIRFLOW_PORT` in `.env`).
- Available local port 8501 for the dashboard.
- Internet access for the first image build.

## Run locally

From the project directory in PowerShell:

```powershell
Copy-Item .env.example .env
```

Edit `.env` and change every password and both Airflow keys before starting. Follow [deployment and credential guidance](docs/deployment.md), including the notes on existing database volumes and URL-encoded database passwords. These settings are for local development. Do not commit `.env` or use this setup as a production deployment.

```powershell
docker compose up -d --build
docker compose ps
docker compose logs airflow-init
```

Visit http://localhost:8088, sign in using the Airflow credentials in `.env`, enable `customer_transaction_analytics`, and trigger it. Check the task log for the processed transaction count. On a first build, the UI can take several minutes to become ready.

Query the outputs using the PostgreSQL user set in `.env` (the example uses `pipeline`):

```powershell
docker compose exec postgres psql -U pipeline -d analytics -c "SELECT * FROM customer_metrics ORDER BY customer_id;"
docker compose exec postgres psql -U pipeline -d analytics -c "SELECT * FROM category_metrics ORDER BY category;"
```

The default input contains 1,200 deterministic synthetic transactions across 2025. The separate six-row test fixture has a total amount of 344.50; customer C001 has three transactions totaling 90.50. Regenerate the default input with `python scripts/generate_data.py`.

With the checked-in dataset, the expected snapshot contains 1,200 transactions, 150 customers and a total amount of 184,336.65.

After a successful run, open the read-only dashboard at http://localhost:8501. It displays totals, daily trends, category amounts, latest run status and data quality. Select **View run history** for the latest 50 attempts, including their duration, checksum, counts and quality details. Amounts in the sample have no assigned currency.

![Dashboard showing the synthetic transaction snapshot](screenshots/dashboard.png)

To stop the services without deleting data, run `docker compose down`. The command `docker compose down -v` also deletes the database and Airflow log volumes. PostgreSQL runs `postgres/init.sql` only when its data volume is first created; use a migration for later schema changes.

## Input contract and quality rules

The CSV columns must appear in this order: `transaction_id,customer_id,transaction_date,category,amount`. IDs and categories must be nonempty; transaction IDs must be unique; dates must use `yyyy-MM-dd`; amounts must be nonnegative decimal numbers with at most 16 integer and two fractional digits. Empty inputs, incorrect headers, malformed records or invalid rows fail the task rather than silently publishing incomplete results. A JSON quality report records counts of input, valid and invalid rows and violations; one row may have multiple violations. For each violation type, it keeps up to five example physical line numbers, not transaction values. Multiline records use their starting line; CSV parser errors use the line where parsing failed. Run history stores reports for successful and validation-failed runs. Counts and amounts are reconciled before the database transaction commits. Each run validates and processes the same private input copy and records its SHA-256 checksum. Producers should publish completed files by atomic rename: copying a file while it is actively being written can still capture incomplete content.

To use another dataset, transform it to this contract or adapt the schema and rules in `spark/transform.py`. Ensure you have permission to use and distribute the data.

## Design limits

Spark runs locally inside the Airflow task; this Compose setup is not a Spark cluster. Spark writes transaction partitions to JDBC staging without collecting the dataset to the driver, then PostgreSQL publishes and recalculates the aggregates in one transaction. The Python CSV validator tracks IDs in memory, and aggregate tables are rebuilt from all transactions on each run, so this is not a fully scalable production design. Interrupted processes may leave a run marked `running` or staging rows behind; investigate before cleaning them up.

## Loading modes

Set `PIPELINE_LOAD_MODE` in `.env` before starting the services:

- `snapshot` (default): the CSV is the complete current dataset; missing transaction IDs are removed.
- `incremental`: the CSV is a batch of new or changed transactions. IDs are upserted, other transactions remain, late-dated transactions are accepted, and repeating the same batch is idempotent. For a changed ID, **the last successfully published batch wins**, regardless of transaction date. This mode has no source watermark, version ordering, deletion feed, or automatic discovery of new files. Supply only the intended batch, and avoid replaying an older correction after a newer one.

Both modes require unique transaction IDs within each input. An advisory transaction lock serializes publication, while per-run staging separates concurrent writes. Per-partition JDBC retries can produce duplicate identical staged rows; publication deduplicates them and rejects conflicting values. A database outage or process kill can leave staging rows requiring operational cleanup.

## Metrics

| Table | Grain | Calculations |
| --- | --- | --- |
| `transactions` | One validated transaction | Source values, with trimmed identifiers and category |
| `customer_metrics` | One customer in the current snapshot | Count and sum of transactions; maximum transaction date |
| `category_metrics` | One category in the current snapshot | Count and sum of transactions |
| `daily_metrics` | One transaction date in the current snapshot | Count and sum of transactions; distinct customers |
| `pipeline_runs` | One processing attempt | Start/end, status, mode, input checksum, counts, report, error and Airflow run ID |

Category names are trimmed but case-sensitive. Amounts are synthetic decimal values; no currency or refund semantics are implied.

## Project layout

- `airflow/dags/transaction_pipeline.py`: orchestration.
- `spark/transform.py`: validation, aggregation, and transactional refresh.
- `postgres/init.sql`: analytics database and tables.
- `data/transactions.csv`: synthetic sample snapshot.
- `docker-compose.yml`: local services.
- `spark/validation.py`: CSV contract and quality report.
- `dashboard/app.py`: local read-only analytics dashboard.
- `scripts/generate_data.py`: reproducible synthetic data generator.
- `tests/`: validation and Spark/PostgreSQL integration checks.

## Tests and existing database migration

The CI workflow provisions a disposable PostgreSQL database and runs the validation and integration tests. To test locally in a Python environment with Java 17, PySpark 3.5.0 and psycopg2 installed, run `python -m unittest discover -s tests -v`. Database integration tests require `PIPELINE_TEST_DATABASE` and connection variables pointing to a **disposable** initialized database; the tests replace its analytics tables. JDBC integration tests also require `PIPELINE_TEST_JDBC` and the PostgreSQL JDBC driver on Spark's classpath. See the workflow for the exact setup.

The bootstrap service applies numbered additive migrations to existing analytics databases and records them in `schema_migrations`; it does not delete the volume. Read [deployment and credential guidance](docs/deployment.md) before changing passwords or encryption keys on an existing installation.

## Troubleshooting

- **A port is in use:** change `AIRFLOW_PORT` for Airflow, or adjust the PostgreSQL/dashboard host bindings in Compose.
- **DAG missing or failing:** check `docker compose logs airflow-scheduler` and the task log in the Airflow UI. Verify that the CSV header and values match the input contract.
- **Database tables missing:** inspect `docker compose logs bootstrap`. PostgreSQL initialization scripts run only on first creation, while the bootstrap service applies tracked migrations to existing databases.
- **Image build fails:** check network access to Docker Hub and PyPI, then retry `docker compose up -d --build`.
