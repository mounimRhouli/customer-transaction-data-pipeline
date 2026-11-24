-- Apply once to an existing analytics database created before these tables existed.
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id TEXT PRIMARY KEY, customer_id TEXT NOT NULL,
    transaction_date DATE NOT NULL, category TEXT NOT NULL,
    amount NUMERIC(18,2) NOT NULL CHECK (amount >= 0)
);
CREATE TABLE IF NOT EXISTS daily_metrics (
    transaction_date DATE PRIMARY KEY, transaction_count BIGINT NOT NULL,
    total_amount NUMERIC(18,2) NOT NULL, unique_customers BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id TEXT PRIMARY KEY, airflow_run_id TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ, status TEXT NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    input_file TEXT NOT NULL, input_count BIGINT, quality_report JSONB, error_message TEXT
);
