CREATE TABLE accounts (
    id         VARCHAR(32)    PRIMARY KEY,
    owner_name VARCHAR(100)   NOT NULL,
    balance    NUMERIC(19, 2) NOT NULL CHECK (balance >= 0),
    currency   VARCHAR(3)     NOT NULL DEFAULT 'USD',
    version    BIGINT         NOT NULL DEFAULT 0
);

CREATE TABLE transactions (
    id              UUID           PRIMARY KEY,
    idempotency_key VARCHAR(100)   NOT NULL,
    request_hash    VARCHAR(64)    NOT NULL,
    from_account    VARCHAR(32)    NOT NULL REFERENCES accounts (id),
    to_account      VARCHAR(32)    NOT NULL REFERENCES accounts (id),
    amount          NUMERIC(19, 2) NOT NULL CHECK (amount > 0),
    status          VARCHAR(16)    NOT NULL,
    failure_reason  VARCHAR(255),
    created_at      TIMESTAMPTZ    NOT NULL,
    updated_at      TIMESTAMPTZ    NOT NULL,
    -- The database, not application code, is the final guard against a
    -- duplicate request creating a second transfer.
    CONSTRAINT uq_transactions_idempotency_key UNIQUE (idempotency_key)
);

-- Transactional outbox: written in the same DB transaction as the business
-- row, published to Kafka afterwards by OutboxPublisher.
CREATE TABLE outbox_events (
    id           UUID         PRIMARY KEY,
    aggregate_id UUID         NOT NULL,
    event_type   VARCHAR(64)  NOT NULL,
    topic        VARCHAR(128) NOT NULL,
    message_key  VARCHAR(64)  NOT NULL,
    payload      TEXT         NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL,
    published_at TIMESTAMPTZ
);

CREATE INDEX idx_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL;

-- Idempotent consumer: an event id is recorded once, in the same DB
-- transaction as the balance change it caused.
CREATE TABLE processed_events (
    event_id     UUID        PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL
);
