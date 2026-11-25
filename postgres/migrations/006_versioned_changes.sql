ALTER TABLE transaction_staging ALTER COLUMN customer_id DROP NOT NULL;
ALTER TABLE transaction_staging ALTER COLUMN transaction_date DROP NOT NULL;
ALTER TABLE transaction_staging ALTER COLUMN category DROP NOT NULL;
ALTER TABLE transaction_staging ALTER COLUMN amount DROP NOT NULL;
ALTER TABLE transaction_staging ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0;
ALTER TABLE transaction_staging ADD COLUMN IF NOT EXISTS operation TEXT NOT NULL DEFAULT 'UPSERT';
CREATE TABLE IF NOT EXISTS transaction_versions (
    transaction_id TEXT PRIMARY KEY, version BIGINT NOT NULL, payload JSONB NOT NULL
);
INSERT INTO transaction_versions (transaction_id, version, payload)
SELECT transaction_id, 0, jsonb_build_object('operation', 'UPSERT', 'customer_id', customer_id,
    'transaction_date', transaction_date, 'category', category, 'amount', amount)
FROM transactions ON CONFLICT (transaction_id) DO NOTHING;
