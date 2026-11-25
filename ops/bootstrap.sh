#!/bin/sh
set -eu
if [ "$PIPELINE_WRITER_USER" = "$PIPELINE_READER_USER" ]; then
  echo 'Writer and reader must use different database roles' >&2
  exit 1
fi
export PGPASSWORD="$POSTGRES_PASSWORD"
PSQL="psql -h postgres -U $POSTGRES_USER -d analytics -v ON_ERROR_STOP=1"
$PSQL -c 'CREATE TABLE IF NOT EXISTS schema_migrations (name TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())'
for file in /migrations/*.sql; do
  name=$(basename "$file")
  case "$name" in *[!a-zA-Z0-9_.-]*) echo 'Invalid migration filename' >&2; exit 1 ;; esac
  applied=$($PSQL -Atc "SELECT COUNT(*) FROM schema_migrations WHERE name='$name'")
  if [ "$applied" = 0 ]; then
    printf "INSERT INTO schema_migrations(name) VALUES ('%s');\n" "$name" | $PSQL --single-transaction -f "$file" -f -
  fi
done
$PSQL -v writer="$PIPELINE_WRITER_USER" -v writer_password="$PIPELINE_WRITER_PASSWORD" -v reader="$PIPELINE_READER_USER" -v reader_password="$PIPELINE_READER_PASSWORD" <<'SQL'
SELECT format('CREATE ROLE %I LOGIN', :'writer') WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname=:'writer') \gexec
SELECT format('CREATE ROLE %I LOGIN', :'reader') WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname=:'reader') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'writer', :'writer_password') \gexec
SELECT format('ALTER ROLE %I WITH LOGIN PASSWORD %L', :'reader', :'reader_password') \gexec
SELECT format('GRANT CONNECT ON DATABASE analytics TO %I, %I', :'writer', :'reader') \gexec
SELECT format('GRANT USAGE ON SCHEMA public TO %I, %I', :'writer', :'reader') \gexec
SELECT format('GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON transactions, transaction_versions, customer_metrics, category_metrics, daily_metrics, pipeline_runs, transaction_staging TO %I', :'writer') \gexec
SELECT format('GRANT SELECT ON transactions, customer_metrics, category_metrics, daily_metrics, pipeline_runs TO %I', :'reader') \gexec
SQL
