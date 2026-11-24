ALTER TABLE pipeline_runs ADD COLUMN IF NOT EXISTS load_mode TEXT NOT NULL DEFAULT 'snapshot';
ALTER TABLE pipeline_runs ADD COLUMN IF NOT EXISTS published_count BIGINT;
