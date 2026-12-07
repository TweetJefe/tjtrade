--liquibase formatted sql

--changeset tjtrade:wallet_balance_events runInTransaction:true splitStatements:false
-- Block concurrent wallet writes until baseline snapshots and both triggers are installed.
LOCK TABLE wallet_balances IN ACCESS EXCLUSIVE MODE;
ALTER TABLE wallet_balances ADD COLUMN wallet_version BIGINT NOT NULL DEFAULT 0 CHECK (wallet_version >= 0);

CREATE TABLE wallet_balance_outbox (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    wallet_id UUID NOT NULL REFERENCES wallet_balances(id) ON DELETE RESTRICT,
    wallet_version BIGINT NOT NULL CHECK (wallet_version >= 0),
    schema_version INTEGER NOT NULL DEFAULT 1 CHECK (schema_version = 1),
    user_id UUID NOT NULL,
    currency VARCHAR(20) NOT NULL,
    available NUMERIC(28, 8) NOT NULL CHECK (available >= 0 AND available < 100000000000000000000),
    locked NUMERIC(28, 8) NOT NULL CHECK (locked >= 0 AND locked < 100000000000000000000),
    occurred_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    published_at TIMESTAMP WITH TIME ZONE,
    UNIQUE (wallet_id, wallet_version)
);
CREATE INDEX idx_wallet_balance_outbox_pending ON wallet_balance_outbox(wallet_id, wallet_version)
    WHERE published_at IS NULL;

-- Existing wallets receive a baseline snapshot without changing their money or timestamps.
INSERT INTO wallet_balance_outbox (wallet_id, wallet_version, user_id, currency, available, locked)
SELECT id, wallet_version, user_id, currency, available, locked FROM wallet_balances;
INSERT INTO outbox_publish_cursor (stream, aggregate_key, last_published_sequence)
SELECT 'wallet.balance.events.v1', id::text, 0 FROM wallet_balances;

-- BEGIN WALLET EVENT TRIGGERS
CREATE FUNCTION maintain_wallet_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        NEW.wallet_version := 0;
    ELSE
        IF (NEW.id, NEW.user_id, NEW.currency) IS DISTINCT FROM (OLD.id, OLD.user_id, OLD.currency) THEN
            RAISE EXCEPTION 'Wallet identity, owner and currency are immutable';
        END IF;
        IF NEW.wallet_version IS DISTINCT FROM OLD.wallet_version THEN
            RAISE EXCEPTION 'Wallet version is managed by the database';
        END IF;
        IF (NEW.available, NEW.locked) IS DISTINCT FROM (OLD.available, OLD.locked) THEN
            NEW.wallet_version := OLD.wallet_version + 1;
        END IF;
    END IF;
    RETURN NEW;
END $$;

CREATE FUNCTION append_wallet_balance_event() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' OR (NEW.available, NEW.locked) IS DISTINCT FROM (OLD.available, OLD.locked) THEN
        INSERT INTO wallet_balance_outbox (wallet_id, wallet_version, user_id, currency, available, locked)
        VALUES (NEW.id, NEW.wallet_version, NEW.user_id, NEW.currency, NEW.available, NEW.locked);
        INSERT INTO outbox_publish_cursor (stream, aggregate_key, last_published_sequence)
        VALUES ('wallet.balance.events.v1', NEW.id::text, 0) ON CONFLICT DO NOTHING;
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER wallet_version_before_write BEFORE INSERT OR UPDATE ON wallet_balances
    FOR EACH ROW EXECUTE FUNCTION maintain_wallet_version();
CREATE TRIGGER wallet_balance_after_write AFTER INSERT OR UPDATE ON wallet_balances
    FOR EACH ROW EXECUTE FUNCTION append_wallet_balance_event();
-- END WALLET EVENT TRIGGERS
