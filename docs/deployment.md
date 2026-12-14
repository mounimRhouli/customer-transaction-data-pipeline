# Deployment and credentials

The default Compose setup is a local demonstration, not a hardened production deployment. It binds its ports to localhost. Before sharing a deployment, use TLS, an authenticated reverse proxy for the dashboard, network isolation, backups, a managed secret store, and an operating procedure for role rotation and incident recovery.

For local or staging experiments, `deploy/compose.hardened.yml` drops Linux capabilities, prevents privilege escalation and limits processes on the application services. Apply it with `docker compose -f docker-compose.yml -f deploy/compose.hardened.yml up -d --build`. It does not provide TLS, authentication for the dashboard, secret management, or a production-ready deployment. Spark needs adequate memory and process limits; tune them for the workload. The Dockerfile pins base-image digests for reproducibility: review and update them intentionally to receive security fixes.

The application uses the slim Airflow 2.8.1 image with the PostgreSQL provider. This lets the pipeline use patched setuptools without the older pin from the optional Google provider in the full image.

The non-blocking Python dependency audit publishes a JSON report of the installed CI environment, including PySpark, the PostgreSQL driver, setuptools, and the scanner. Review the report for findings even when the workflow passes. Container images and operating-system packages require separate scans.

Copy `.env.example` to `.env` and replace **all** example passwords and both Airflow keys. Never commit the resulting file. Generate a unique Fernet key and webserver key with Python:

```powershell
python -c "import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"
python -c "import secrets; print(secrets.token_urlsafe(48))"
```

The database password in the Airflow SQLAlchemy URL must be URL encoded if it contains reserved URL characters. Changing `POSTGRES_PASSWORD` after the database volume is initialized does not rotate the existing PostgreSQL password; rotate the role explicitly before updating the configuration. Existing Airflow encrypted data requires a planned Fernet-key rotation, not simply replacing the key.

The bootstrap service runs numbered migrations in order and records each successful migration in `schema_migrations`; each migration and its ledger entry run in one transaction. It creates separate login roles for the pipeline writer and dashboard reader, grants the writer only the table operations it needs, and grants the reader SELECT only. Bootstrap itself uses the PostgreSQL administrative role and the role passwords from the environment; restrict access to the Docker host and do not treat it as a production secret manager.

For runtime writer and reader passwords, `ops/compose.runtime-secrets.yml` can mount external files instead of exposing those two passwords in service environments. The files must contain the exact passwords configured during bootstrap, with at most a trailing newline, and must be readable by the container user. For example, after securely creating the files outside the repository:

```powershell
$env:PIPELINE_WRITER_SECRET_FILE = 'C:\secure\pipeline-writer.txt'
$env:PIPELINE_READER_SECRET_FILE = 'C:\secure\pipeline-reader.txt'
docker compose --env-file .env -f docker-compose.yml -f ops/compose.runtime-secrets.yml up -d
```

Keep the file paths and contents protected. Local Compose file-backed secrets are host files, not an encrypted secret-management service. PostgreSQL bootstrap credentials, Airflow metadata database credentials, and Airflow keys are still supplied through the environment in this example; use a platform secret manager and an appropriately secured deployment for those in production. Runtime clients support `PIPELINE_DB_SSLMODE` and `PIPELINE_DB_SSLROOTCERT`; a production database should use `verify-full`, a matching hostname, a trusted CA mounted into every client container, and a server configured for TLS. The bundled local PostgreSQL server is not configured for TLS. Airflow metadata and bootstrap connections need separate TLS configuration.

For monitoring, run `docker compose exec airflow-scheduler python /opt/pipeline/spark/monitor.py`. It exits nonzero if the latest run failed, no runs exist, or a running attempt exceeds `PIPELINE_STALE_MINUTES` (default 60). Set `PIPELINE_MAX_SUCCESS_AGE_HOURS` to a positive number to alert if the last successful run is too old; zero disables freshness checks. The command does not send notifications or change database records. Investigate interrupted attempts and remove abandoned staging rows only after confirming no matching job is still running. Quarantine files can contain input values; restrict access and establish a retention period appropriate to the data.

Optionally enable the `customer_transaction_monitor` DAG in Airflow. It runs the same check hourly and marks its task failed when the check is unhealthy, making the alert visible in the Airflow UI and logs. It starts paused in the default setup and does not send email or external notifications. Connect a deployment-specific alerting service if notifications outside Airflow are required.

## Incident recovery

1. Check the Airflow run and task logs, and verify whether its process is still active. A stale timestamp alone does not prove the process is dead.
2. Run `docker compose exec airflow-scheduler python /opt/pipeline/ops/recovery.py` to inspect stale attempts and staging rows. The tool limits inspection output to 100 entries.
3. For a completed run older than the configured threshold, preview a specific cleanup with `--cleanup RUN_ID`. Add `--apply` only after reviewing the result. Running and unknown runs are protected; this tool does not alter run state or quarantine files.
4. Review quarantine files only in a protected environment. They contain original values. Set a retention period for your data and securely remove expired files according to that policy; the project does not automatically delete them.

## Local backup and restore check

The integration suite tests `pg_dump` and `pg_restore` against a uniquely named disposable database and compares transaction totals. It does not replace production backup policies or cover Airflow metadata, secrets, and encryption keys. Store backups securely and test recovery regularly. For a manual local check, substitute your configured PostgreSQL user for `pipeline`:

```powershell
docker compose exec postgres pg_dump -U pipeline -d analytics -Fc -f /tmp/analytics.dump
docker compose cp postgres:/tmp/analytics.dump ./analytics.dump
docker compose exec postgres createdb -U pipeline restore_check_test
docker compose exec postgres pg_restore -U pipeline -d restore_check_test --no-owner --no-privileges --exit-on-error /tmp/analytics.dump
docker compose exec postgres psql -U pipeline -d restore_check_test -c "SELECT COUNT(*), COALESCE(SUM(amount),0) FROM transactions;"
```

The restore creates a new database and fails if the name already exists; never restore over a database you need to keep. Compare its totals to the source, protect both the archive and restored data, and remove them only when you no longer need them. Dump files are ignored by Git. A complete disaster recovery plan must separately cover the Airflow metadata database and its Fernet key, tested restoration order, permissions, and backups stored outside the Docker host.
