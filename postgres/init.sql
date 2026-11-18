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
