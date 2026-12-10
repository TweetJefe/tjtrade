--liquibase formatted sql

--changeset tjtrade:matching_cancellation_results runInTransaction:true
ALTER TABLE matching_order ADD COLUMN cancelled_quantity NUMERIC(18, 8) NOT NULL DEFAULT 0;
ALTER TABLE matching_order ADD CONSTRAINT ck_matching_cancelled_quantity
    CHECK (cancelled_quantity >= 0 AND cancelled_quantity + remaining_quantity <= quantity
        AND (cancelled_quantity = 0 OR remaining_quantity = 0));

-- Inbox records target identities, including targets of ORDER_NOT_FOUND rejections.
-- Admission commands still have exactly one receipt per order.
ALTER TABLE matching_inbox DROP CONSTRAINT matching_inbox_order_id_fkey;
ALTER TABLE matching_inbox DROP CONSTRAINT matching_inbox_consumer_order_id_key;
ALTER TABLE matching_inbox ADD COLUMN command_type VARCHAR(100) NOT NULL DEFAULT 'OrderPlaced';
ALTER TABLE matching_inbox ADD COLUMN cancellation_id UUID;
ALTER TABLE matching_inbox ADD CONSTRAINT ck_matching_command_identity CHECK (
    (command_type = 'OrderPlaced' AND cancellation_id IS NULL)
    OR (command_type = 'OrderCancellationRequested' AND cancellation_id IS NOT NULL));
CREATE UNIQUE INDEX uq_matching_admission_receipt ON matching_inbox(consumer, order_id)
    WHERE command_type = 'OrderPlaced';
CREATE UNIQUE INDEX uq_matching_cancellation_receipt ON matching_inbox(consumer, cancellation_id)
    WHERE command_type = 'OrderCancellationRequested';

ALTER TABLE matching_result_outbox ADD COLUMN event_type VARCHAR(100) NOT NULL DEFAULT 'MatchingCompleted'
    CHECK (event_type IN ('MatchingCompleted', 'OrderCancellationCompleted'));
