--liquibase formatted sql

--changeset tjtrade:ledger_atomic_settlement runInTransaction:true
--preconditions onFail:HALT onError:HALT
--precondition-sql-check expectedResult:0 SELECT count(*) FROM ledger_matching_inbox WHERE status = 'APPLIED'
-- The previous application only received results; allocation or receipt is not settlement.
ALTER TABLE ledger_matching_inbox_cursor ADD COLUMN last_applied_sequence BIGINT NOT NULL DEFAULT 0;
ALTER TABLE ledger_matching_inbox_cursor ADD CONSTRAINT ck_ledger_applied_sequence
    CHECK (last_applied_sequence >= 0 AND last_applied_sequence <= last_received_sequence);

-- Keep legacy rows intact, but every new settlement trade records its durable source.
ALTER TABLE trades ADD COLUMN source_consumer VARCHAR(100);
ALTER TABLE trades ADD COLUMN source_event_id UUID;
ALTER TABLE trades ADD CONSTRAINT fk_trade_matching_result
    FOREIGN KEY (source_consumer, source_event_id) REFERENCES ledger_matching_inbox(consumer, event_id) ON DELETE RESTRICT;
ALTER TABLE trades ADD CONSTRAINT ck_trade_source
    CHECK ((source_consumer IS NULL AND source_event_id IS NULL)
        OR (source_consumer IS NOT NULL AND source_event_id IS NOT NULL));
CREATE INDEX idx_trade_matching_result ON trades(source_consumer, source_event_id);
