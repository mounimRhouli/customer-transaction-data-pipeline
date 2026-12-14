# Customer Transaction Data Pipeline

An end-to-end data engineering example that uses Apache Airflow, PySpark, Docker, and PostgreSQL to process customer transactions and generate analytics.

The example asks how transaction activity, customer spending, and category totals change over time. It uses generated data for demonstration and does not represent a real business or currency.

## What it does

Airflow runs a daily job that copies and validates a CSV input, stages it in PostgreSQL with PySpark, and atomically publishes transaction analytics. The input is synthetic; the amounts are illustrative and have no assigned currency.

```text
CSV snapshot or versioned incremental batch
  -> Airflow input check -> private copy + checksum -> validation / quarantine
  -> Spark JDBC staging -> PostgreSQL atomic publish -> Airflow verification
                                                       -> dashboard + SQL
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

For a complete local demo, trigger the DAG in snapshot mode, check those totals in the dashboard, then use the incremental example in the [data dictionary](docs/data-dictionary.md). When using incremental mode, configure the inbox as described below and trigger a new DAG run. The data is synthetic; the dashboard illustrates the calculations rather than real-world results.

After a successful run, open the read-only dashboard at http://localhost:8501. It displays totals, daily and monthly trends, top customers, category shares, latest run status and data quality. It compares the latest two successful runs and warns when counts or amounts change by 50% or more. Select **View run history** for the latest 50 attempts, including their duration, checksum, counts and quality details. Amounts in the sample have no assigned currency.

![Dashboard showing the synthetic transaction snapshot](screenshots/dashboard.png)

To stop the services without deleting data, run `docker compose down`. The command `docker compose down -v` also deletes the database and Airflow log volumes. PostgreSQL runs `postgres/init.sql` only when its data volume is first created; use a migration for later schema changes.

## Input contract and quality rules

Snapshot CSV columns must appear in this order: `transaction_id,customer_id,transaction_date,category,amount`; incremental CSVs add `version,operation`. See the [data dictionary](docs/data-dictionary.md) for the full contract. Empty inputs, incorrect headers, malformed records or invalid rows fail the entire task. Parseable rejected rows and their reasons are written locally to `quarantine/<run_id>.jsonl`; these files can contain sensitive data and are excluded from Git. A JSON quality report records row and violation counts and up to five example physical line numbers per violation type, without transaction values. Multiline records use their starting line; parser errors use the line where parsing failed. Each run validates and processes the same private input copy and records its SHA-256 checksum. Producers should publish completed files by atomic rename: copying a file while it is actively being written can still capture incomplete content.

To use another dataset, transform it to this contract or adapt the schema and rules in `spark/transform.py`. Ensure you have permission to use and distribute the data.

## Design limits

Spark runs locally inside the Airflow task; this Compose setup is not a Spark cluster. Spark writes transaction partitions to JDBC staging without collecting the dataset to the driver, then PostgreSQL publishes and recalculates the aggregates in one transaction. The Python CSV validator tracks IDs in memory, and aggregate tables are rebuilt from all transactions on each run, so this is not a fully scalable production design. Interrupted processes may leave a run marked `running` or staging rows behind; investigate before cleaning them up.

## Loading modes

Set `PIPELINE_LOAD_MODE` in `.env` before starting the services:

- `snapshot` (default): the CSV is the complete current dataset; missing transaction IDs are removed.
- `incremental`: the CSV must add `version,operation` after the five snapshot columns. A source-assigned positive version controls updates; lower versions are ignored, equal versions must have identical payloads, and higher versions win. `DELETE` removes the active row while preserving a versioned tombstone. A higher version can restore it. There is no source watermark.

For optional local inbox processing, set `PIPELINE_LOAD_MODE=incremental` and `PIPELINE_INPUT_DIR=/opt/pipeline/data/inbox` in `.env`, create `data/inbox`, and publish completed `.csv` files there by atomic rename. Files are examined in filename order; successful checksums since the last successful snapshot are skipped, up to `PIPELINE_MAX_BATCHES` new files are processed per scheduled run (default 10), and files remain on disk. A failed batch stops processing so it can be corrected or moved by an operator; the next schedule retries it. No new files causes the task to be skipped. A session lock prevents concurrent inbox processors. The inbox is local and ignored by Git; it is not a durable queue or a source watermark.

Both modes require unique transaction IDs within each input. Snapshot mode resets versions and tombstones. If any incremental version exists, the pipeline refuses a snapshot unless `PIPELINE_ALLOW_SNAPSHOT_RESET=true` is explicitly set; this override erases version protection, so coordinate it with incremental producers and remove it afterward. The gate does not provide a source watermark. An advisory transaction lock serializes publication, while per-run staging separates concurrent writes. Per-partition JDBC retries can produce duplicate identical staged rows; publication deduplicates them and rejects conflicting values. A database outage or process kill can leave staging rows requiring operational cleanup. See the [data dictionary](docs/data-dictionary.md) for contracts and examples.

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
- `scripts/benchmark.py`: local synthetic performance measurement.
- `ops/recovery.py`: inspect stale runs and guarded staging cleanup.
- `tests/`: validation and Spark/PostgreSQL integration checks.

## Tests and existing database migration

The CI workflow provisions a disposable PostgreSQL database and runs the validation and integration tests. To run the tests locally, use Java 17 and a Python 3.11 virtual environment, install the CI dependencies with `python -m pip install -r requirements-ci.txt`, then run `python -m unittest discover -s tests -v`. Database integration tests require `PIPELINE_TEST_DATABASE` and connection variables pointing to a **disposable** initialized database because the tests replace its analytics tables. JDBC integration tests also require `PIPELINE_TEST_JDBC` and the PostgreSQL JDBC driver on Spark's classpath. See the workflow for the exact setup.

The separate Docker end-to-end workflow builds a clean isolated stack, runs the Airflow DAG, checks the results, exercises the hardened overlay, and tests inbox replay handling. The repository currently has no selected license; the owner should choose one before inviting reuse or contributions.

The bootstrap service applies numbered additive migrations to existing analytics databases and records them in `schema_migrations`; it does not delete the volume. Read [deployment and credential guidance](docs/deployment.md) before changing passwords or encryption keys on an existing installation.

## Recovery and performance

Inspect stale running attempts and staging rows with `docker compose exec airflow-scheduler python /opt/pipeline/ops/recovery.py`. Preview cleanup for a particular old terminal run with `--cleanup RUN_ID`; add `--apply` to delete only that run's staging rows. The default minimum age is 24 hours (`--stale-hours` changes it). Running and unknown runs cannot be cleaned with this tool. Review Airflow and database state before any cleanup; this tool does not change run statuses or remove quarantine files.

To benchmark synthetic local computation without changing a database, run from PowerShell after building the image:

```powershell
docker compose run --rm --no-deps -v "${PWD}:/workspace" -w /workspace airflow-scheduler python scripts/benchmark.py --rows 10000 --output benchmarks/results/local.json
```

The report records generation, validation, Spark startup and aggregation times, Python `tracemalloc` peak, and sampled JVM heap. By default it excludes JDBC and database loading. To include JDBC publication, use `--jdbc --confirm-disposable-database` with `PIPELINE_TEST_DATABASE=1` and a database name ending in `_test`; **the benchmark replaces that database's analytics data**. Airflow scheduling, full process RSS and unsampled memory peaks remain excluded. Results are machine-specific and the output directory is ignored by Git.

## Troubleshooting

- **A port is in use:** change `AIRFLOW_PORT` for Airflow, or adjust the PostgreSQL/dashboard host bindings in Compose.
- **DAG missing or failing:** check `docker compose logs airflow-scheduler` and the task log in the Airflow UI. Verify that the CSV header and values match the input contract.
- **Database tables missing:** inspect `docker compose logs bootstrap`. PostgreSQL initialization scripts run only on first creation, while the bootstrap service applies tracked migrations to existing databases.
- **Image build fails:** check network access to Docker Hub and PyPI, then retry `docker compose up -d --build`.
