CREATE TABLE IF NOT EXISTS file_ingestion_log (
    id              SERIAL PRIMARY KEY,
    file_name       VARCHAR(255) NOT NULL,
    file_size       BIGINT NOT NULL,
    file_hash       VARCHAR(64) NOT NULL,       -- SHA-256, real idempotency key
    status          VARCHAR(20) NOT NULL,        -- PROCESSING, SUCCESS, FAILED
    rows_ingested   INTEGER DEFAULT 0,
    rows_rejected   INTEGER DEFAULT 0,
    error_message   TEXT,
    started_at      TIMESTAMP NOT NULL DEFAULT now(),
    completed_at    TIMESTAMP,
    UNIQUE (file_hash)
);

CREATE TABLE IF NOT EXISTS transactions (
    id                  BIGSERIAL PRIMARY KEY,
    transaction_id      VARCHAR(50) NOT NULL,
    store_id            VARCHAR(50),
    amount              NUMERIC(12, 2),
    status              VARCHAR(20),
    transaction_date    TIMESTAMP NOT NULL,
    source_file_id      INTEGER REFERENCES file_ingestion_log(id),
    ingested_at         TIMESTAMP NOT NULL DEFAULT now(),
    UNIQUE (transaction_id)
);

CREATE INDEX IF NOT EXISTS idx_txn_date ON transactions (transaction_date);
CREATE INDEX IF NOT EXISTS idx_txn_store ON transactions (store_id);
CREATE INDEX IF NOT EXISTS idx_txn_status ON transactions (status);