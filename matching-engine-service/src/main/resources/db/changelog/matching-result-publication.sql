--liquibase formatted sql

--changeset tjtrade:matching_result_publication runInTransaction:true
--preconditions onFail:HALT onError:HALT
--precondition-sql-check expectedResult:0 SELECT count(*) FROM matching_result_outbox WHERE published_at IS NOT NULL
--precondition-sql-check expectedResult:0 SELECT count(*) FROM matching_result_outbox o WHERE NOT EXISTS (SELECT 1 FROM matching_market m WHERE m.symbol = o.symbol)
--precondition-sql-check expectedResult:0 SELECT count(*) FROM matching_market m WHERE m.last_sequence <> (SELECT count(*) FROM matching_result_outbox o WHERE o.symbol = m.symbol) OR (m.last_sequence > 0 AND ((SELECT min(sequence) FROM matching_result_outbox o WHERE o.symbol = m.symbol) <> 1 OR (SELECT max(sequence) FROM matching_result_outbox o WHERE o.symbol = m.symbol) <> m.last_sequence))
-- A dedicated publication lock keeps Kafka latency away from the matching admission lock.
CREATE TABLE matching_result_publish_cursor (
    symbol VARCHAR(20) PRIMARY KEY REFERENCES matching_market(symbol) ON DELETE RESTRICT,
    last_published_sequence BIGINT NOT NULL DEFAULT 0 CHECK (last_published_sequence >= 0)
);

-- A sequence allocation is not evidence that Kafka committed a result.
INSERT INTO matching_result_publish_cursor (symbol, last_published_sequence)
SELECT symbol, 0 FROM matching_market;

CREATE INDEX idx_matching_result_outbox_pending ON matching_result_outbox(symbol, sequence)
    WHERE published_at IS NULL;
