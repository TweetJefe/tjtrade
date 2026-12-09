-- Run as tjtrade_migration after all three application changelogs, before starting runtime services.
BEGIN;
SET LOCAL search_path = pg_catalog, public;

REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;

-- Table REVOKE does not remove old column grants. Clear these before applying the allowlist.
DO $$
DECLARE object record;
BEGIN
    FOR object IN SELECT c.oid::regclass AS name, string_agg(quote_ident(a.attname), ', ') AS columns
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
        WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p', 'v', 'm') GROUP BY c.oid
    LOOP
        EXECUTE format('REVOKE SELECT (%1$s), INSERT (%1$s), UPDATE (%1$s), REFERENCES (%1$s) ON %2$s FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching', object.columns, object.name);
    END LOOP;
END $$;

GRANT SELECT, INSERT, UPDATE ON public.users TO tjtrade_user;
GRANT SELECT, INSERT, UPDATE ON public.wallet_balances, public.wallet_operation,
    public.orders, public.trades, public.fund_reservation, public.outbox_event,
    public.outbox_sequence, public.outbox_publish_cursor, public.wallet_balance_outbox,
    public.ledger_matching_inbox, public.ledger_matching_inbox_cursor, public.order_cancellation TO tjtrade_ledger;
GRANT EXECUTE ON FUNCTION public.maintain_wallet_version(), public.append_wallet_balance_event(),
    public.wallet_owner_is_active(uuid) TO tjtrade_ledger;
GRANT SELECT, INSERT, UPDATE ON public.matching_market, public.matching_order,
    public.matching_inbox, public.matching_result_outbox, public.matching_result_publish_cursor TO tjtrade_matching;

-- No runtime role receives DELETE, TRUNCATE, REFERENCES, TRIGGER, DDL, GRANT OPTION,
-- archive accounts access, Liquibase access, or membership in the migration role.
COMMIT;
