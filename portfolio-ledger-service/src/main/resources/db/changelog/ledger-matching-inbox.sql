--liquibase formatted sql

--changeset tjtrade:ledger_matching_inbox runInTransaction:true
CREATE TABLE ledger_matching_inbox_cursor (
    consumer VARCHAR(100) NOT NULL,
    symbol VARCHAR(20) NOT NULL,
    last_received_sequence BIGINT NOT NULL DEFAULT 0 CHECK (last_received_sequence >= 0),
    PRIMARY KEY (consumer, symbol)
);

CREATE TABLE ledger_matching_inbox (
    consumer VARCHAR(100) NOT NULL,
    event_id UUID NOT NULL,
    command_event_id UUID NOT NULL REFERENCES outbox_event(event_id) ON DELETE RESTRICT,
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE RESTRICT,
    symbol VARCHAR(20) NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence > 0),
    schema_version INTEGER NOT NULL CHECK (schema_version = 1),
    payload_hash VARCHAR(64) NOT NULL CHECK (char_length(payload_hash) = 64),
    payload JSONB NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'RECEIVED' CHECK (status IN ('RECEIVED', 'APPLIED')),
    received_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    applied_at TIMESTAMP WITH TIME ZONE,
    PRIMARY KEY (consumer, event_id),
    UNIQUE (consumer, command_event_id),
    UNIQUE (consumer, order_id),
    UNIQUE (consumer, symbol, sequence),
    FOREIGN KEY (consumer, symbol) REFERENCES ledger_matching_inbox_cursor(consumer, symbol) ON DELETE RESTRICT,
    CONSTRAINT ck_ledger_matching_inbox_status CHECK (
        (status = 'RECEIVED' AND applied_at IS NULL)
        OR (status = 'APPLIED' AND applied_at IS NOT NULL)
    )
);

CREATE INDEX idx_ledger_matching_inbox_pending ON ledger_matching_inbox(consumer, symbol, sequence)
    WHERE status = 'RECEIVED';
