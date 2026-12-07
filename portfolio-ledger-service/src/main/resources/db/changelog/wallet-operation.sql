--liquibase formatted sql

--changeset tjtrade:wallet_operation runInTransaction:true
CREATE TABLE wallet_operation (
    operation_id UUID PRIMARY KEY,
    wallet_id UUID NOT NULL REFERENCES wallet_balances(id) ON DELETE RESTRICT,
    initiator_id UUID NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    source_kind VARCHAR(30) NOT NULL CHECK (source_kind = 'SIMULATOR_USER'),
    operation_type VARCHAR(20) NOT NULL CHECK (operation_type IN ('DEPOSIT', 'WITHDRAWAL')),
    currency VARCHAR(20) NOT NULL,
    amount NUMERIC(28, 8) NOT NULL CHECK (amount > 0 AND amount < 100000000000000000000),
    outcome VARCHAR(30) NOT NULL DEFAULT 'PENDING'
        CHECK (outcome IN ('PENDING', 'APPLIED', 'INSUFFICIENT_FUNDS', 'BALANCE_LIMIT_EXCEEDED', 'USER_NOT_ACTIVE')),
    available_after NUMERIC(28, 8),
    locked_after NUMERIC(28, 8),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMP WITH TIME ZONE,
    CONSTRAINT ck_wallet_operation_result CHECK (
        (outcome = 'PENDING' AND available_after IS NULL AND locked_after IS NULL AND completed_at IS NULL)
        OR (outcome <> 'PENDING' AND available_after IS NOT NULL AND locked_after IS NOT NULL
            AND completed_at IS NOT NULL
            AND available_after >= 0 AND available_after < 100000000000000000000
            AND locked_after >= 0 AND locked_after < 100000000000000000000)
    )
);
CREATE INDEX idx_wallet_operation_wallet_created ON wallet_operation(wallet_id, created_at, operation_id);
