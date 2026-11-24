# Customer Transaction Data Pipeline

An end-to-end data engineering example that uses Apache Airflow, PySpark, Docker, and PostgreSQL to process customer transactions and generate analytics.

## What it does

Airflow runs a daily job that reads a complete CSV snapshot, validates it with PySpark, and refreshes two PostgreSQL tables in one transaction. The input is a small synthetic dataset created for this project; the amounts are illustrative and have no assigned currency.

```text
CSV snapshot -> Airflow task -> PySpark validation and aggregation -> PostgreSQL
                    |                                                    |
            input / refresh / verify                               dashboard + SQL
```

The tables are `transactions` (one row per transaction), `customer_metrics` (one row per customer), `category_metrics` (one row per category), and `daily_metrics` (one row per date). `pipeline_runs` records processing attempts, their status and quality reports. A failed validation or load leaves the previous database snapshot intact. Each successful run replaces the complete output, including removing groups no longer present in the input. The daily schedule reprocesses the full file; it is not an incremental or date-partitioned pipeline.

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

Edit `.env` and change both passwords before starting. These settings are for local development. Do not commit `.env` or use this setup as a production deployment.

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

After a successful run, open the read-only dashboard at http://localhost:8501. It displays snapshot totals, category amounts, and recent daily metrics. Amounts in the sample have no assigned currency.

![Dashboard showing the synthetic transaction snapshot](screenshots/dashboard.png)

To stop the services without deleting data, run `docker compose down`. The command `docker compose down -v` also deletes the database and Airflow log volumes. PostgreSQL runs `postgres/init.sql` only when its data volume is first created; use a migration for later schema changes.

## Input contract and quality rules

The CSV columns must appear in this order: `transaction_id,customer_id,transaction_date,category,amount`. IDs and categories must be nonempty; transaction IDs must be unique; dates must use `yyyy-MM-dd`; amounts must be nonnegative decimal numbers with at most 16 integer and two fractional digits. Empty inputs, incorrect headers, malformed records or invalid rows fail the task rather than silently publishing incomplete results. A JSON quality report records counts of input, valid and invalid rows and violations; one row may have multiple violations. Run history stores reports for successful and validation-failed runs. Counts and amounts are reconciled before the database transaction commits.

To use another dataset, transform it to this contract or adapt the schema and rules in `spark/transform.py`. Ensure you have permission to use and distribute the data.

## Design limits

Spark runs locally inside the Airflow task; this is not a Spark cluster. Transactions and aggregates are collected to the driver before loading PostgreSQL, making this suitable for small demonstrations rather than large datasets. Production extensions include distributed staging writes, incremental processing, monitoring, secrets management, and secure Airflow configuration. Keep the input file unchanged while a run is processing it. Interrupted processes can leave a run marked `running`; investigate those records operationally.

For incremental processing, a future implementation would need stable transaction IDs, a watermark or change feed, handling for updates and late records, and idempotent merges. For large inputs, Spark can write partitions to staging tables via JDBC and a database transaction can validate and publish the staging data. These approaches are deliberately not implemented by this snapshot demo.

## Metrics

| Table | Grain | Calculations |
| --- | --- | --- |
| `transactions` | One validated transaction | Source values, with trimmed identifiers and category |
| `customer_metrics` | One customer in the current snapshot | Count and sum of transactions; maximum transaction date |
| `category_metrics` | One category in the current snapshot | Count and sum of transactions |
| `daily_metrics` | One transaction date in the current snapshot | Count and sum of transactions; distinct customers |
| `pipeline_runs` | One processing attempt | Start/end times, status, input count, report, error and Airflow run ID |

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

The CI workflow provisions a disposable PostgreSQL database and runs the validation and integration tests. To test locally in a Python environment with Java 17, PySpark 3.5.0 and psycopg2 installed, run `python -m unittest discover -s tests -v`. Database integration tests are skipped unless `PIPELINE_TEST_DATABASE` is set and `PIPELINE_DB_HOST`, `PIPELINE_DB_NAME`, `PIPELINE_DB_USER` and `PIPELINE_DB_PASSWORD` point to a **disposable** initialized database; the tests replace its analytics tables.

If upgrading an existing database created before the transaction, daily metrics and run tables were added, apply the migration without deleting its volume:

```powershell
docker compose exec postgres psql -U pipeline -d analytics -v ON_ERROR_STOP=1 -f /docker-entrypoint-initdb.d/migrations/001_snapshot_tables.sql
```

Change `pipeline` to the configured PostgreSQL user. For a fresh database, the normal initialization creates these tables.

## Troubleshooting

- **A port is in use:** change `AIRFLOW_PORT` for Airflow, or adjust the PostgreSQL/dashboard host bindings in Compose.
- **DAG missing or failing:** check `docker compose logs airflow-scheduler` and the task log in the Airflow UI. Verify that the CSV header and values match the input contract.
- **Database tables missing:** for an existing volume, apply the migration above. PostgreSQL initialization scripts only run on first creation of the volume.
- **Image build fails:** check network access to Docker Hub and PyPI, then retry `docker compose up -d --build`.
