CREATE DATABASE analytics;
\connect analytics

CREATE TABLE customer_metrics (
    customer_id TEXT PRIMARY KEY,
    transaction_count BIGINT NOT NULL,
    total_amount NUMERIC(18,2) NOT NULL,
    last_transaction_date DATE NOT NULL
);

CREATE TABLE category_metrics (
    category TEXT PRIMARY KEY,
    transaction_count BIGINT NOT NULL,
    total_amount NUMERIC(18,2) NOT NULL
);

CREATE TABLE transactions (
    transaction_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    transaction_date DATE NOT NULL,
    category TEXT NOT NULL,
    amount NUMERIC(18,2) NOT NULL CHECK (amount >= 0)
);

CREATE TABLE daily_metrics (
    transaction_date DATE PRIMARY KEY,
    transaction_count BIGINT NOT NULL,
    total_amount NUMERIC(18,2) NOT NULL,
    unique_customers BIGINT NOT NULL
);

CREATE TABLE transaction_staging (
    run_id TEXT NOT NULL,
    transaction_id TEXT NOT NULL,
    customer_id TEXT,
    transaction_date DATE,
    category TEXT,
    amount NUMERIC(18,2),
    version BIGINT NOT NULL DEFAULT 0,
    operation TEXT NOT NULL DEFAULT 'UPSERT'
);
CREATE INDEX transaction_staging_run_idx ON transaction_staging (run_id);

CREATE TABLE transaction_versions (
    transaction_id TEXT PRIMARY KEY,
    version BIGINT NOT NULL,
    payload JSONB NOT NULL
);

CREATE TABLE pipeline_runs (
    run_id TEXT PRIMARY KEY,
    airflow_run_id TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ,
    status TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    input_file TEXT NOT NULL,
    input_sha256 TEXT,
    load_mode TEXT NOT NULL DEFAULT 'snapshot' CHECK (load_mode IN ('snapshot', 'incremental')),
    published_count BIGINT,
    published_total NUMERIC(18,2),
    input_count BIGINT,
    quality_report JSONB,
    error_message TEXT
);
