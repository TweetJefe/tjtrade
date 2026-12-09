--liquibase formatted sql

--changeset tjtrade:ledger_order_cancellation
CREATE TABLE order_cancellation (
    cancellation_id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE RESTRICT,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    symbol VARCHAR(20) NOT NULL,
    status VARCHAR(20) NOT NULL,
    reason VARCHAR(30),
    requested_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT ck_order_cancellation_outcome CHECK (
        (status = 'REQUESTED' AND reason IS NULL)
        OR (status = 'REJECTED' AND reason IS NOT NULL
            AND reason IN ('ORDER_FILLED', 'ORDER_CANCELLED', 'ORDER_REJECTED', 'ALREADY_REQUESTED'))
    )
);

CREATE UNIQUE INDEX uq_order_cancellation_pending ON order_cancellation(order_id) WHERE status = 'REQUESTED';
CREATE INDEX idx_order_cancellation_owner ON order_cancellation(user_id, order_id);
