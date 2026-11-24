CREATE TABLE IF NOT EXISTS transaction_staging (
    run_id TEXT NOT NULL, transaction_id TEXT NOT NULL, customer_id TEXT NOT NULL,
    transaction_date DATE NOT NULL, category TEXT NOT NULL, amount NUMERIC(18,2) NOT NULL
);
CREATE INDEX IF NOT EXISTS transaction_staging_run_idx ON transaction_staging (run_id);
