# Customer Transaction Data Pipeline

An end-to-end data engineering example that uses Apache Airflow, PySpark, Docker, and PostgreSQL to process customer transactions and generate analytics.

## What it does

Airflow runs a daily job that reads a complete CSV snapshot, validates it with PySpark, and refreshes two PostgreSQL tables in one transaction. The input is a small synthetic dataset created for this project; the amounts are illustrative and have no assigned currency.

```text
CSV snapshot -> Airflow task -> PySpark validation and aggregation -> PostgreSQL
```

The tables are `customer_metrics` (one row per customer, including transaction count, total amount, and most recent transaction date) and `category_metrics` (one row per category, with transaction count and total amount). A failed validation or load leaves the previous database snapshot intact. Each successful run replaces the complete output, including removing groups no longer present in the input. The daily schedule reprocesses the full file; it is not an incremental or date-partitioned pipeline.

## Requirements

- Docker Desktop with the Linux container engine running and Docker Compose.
- Available local ports 8080 and 5433.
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

Visit http://localhost:8080, sign in using the Airflow credentials in `.env`, enable `customer_transaction_analytics`, and trigger it. Check the task log for the processed transaction count. On a first build, the UI can take several minutes to become ready.

Query the outputs using the PostgreSQL user set in `.env` (the example uses `pipeline`):

```powershell
docker compose exec postgres psql -U pipeline -d analytics -c "SELECT * FROM customer_metrics ORDER BY customer_id;"
docker compose exec postgres psql -U pipeline -d analytics -c "SELECT * FROM category_metrics ORDER BY category;"
```

For the included sample, there are six transactions, three customers, three categories, and a total amount of 344.50. Customer C001 has three transactions totaling 90.50.

To stop the services without deleting data, run `docker compose down`. The command `docker compose down -v` also deletes the database and Airflow log volumes. PostgreSQL runs `postgres/init.sql` only when its data volume is first created; use a migration for later schema changes.

## Input contract and quality rules

The CSV columns must appear in this order: `transaction_id,customer_id,transaction_date,category,amount`. IDs and categories must be nonempty; transaction IDs must be unique; dates must use `yyyy-MM-dd`; amounts must be nonnegative decimal numbers. Empty inputs or invalid rows fail the task rather than silently publishing incomplete results. Customer and category output counts are checked against the input count before the database transaction commits.

To use another dataset, transform it to this contract or adapt the schema and rules in `spark/transform.py`. Ensure you have permission to use and distribute the data.

## Design limits

Spark runs locally inside the Airflow task; this is not a Spark cluster. Aggregates are collected to the driver before loading PostgreSQL, making this suitable for small demonstrations rather than large datasets. Production extensions include distributed staging writes, schema migrations, monitoring, secrets management, secure Airflow configuration, and more comprehensive integration tests.

## Project layout

- `airflow/dags/transaction_pipeline.py`: orchestration.
- `spark/transform.py`: validation, aggregation, and transactional refresh.
- `postgres/init.sql`: analytics database and tables.
- `data/transactions.csv`: synthetic sample snapshot.
- `docker-compose.yml`: local services.
