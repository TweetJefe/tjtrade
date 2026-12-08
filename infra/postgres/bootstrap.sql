-- Administrative provisioning for a dedicated TJTrade database. Never run from an application.
BEGIN;
SET LOCAL search_path = pg_catalog, public;

DO $$
DECLARE
    role_name text;
    object record;
BEGIN
    IF NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) THEN
        RAISE EXCEPTION 'Database bootstrap requires a PostgreSQL administrator';
    END IF;

    FOREACH role_name IN ARRAY ARRAY['tjtrade_migration', 'tjtrade_user', 'tjtrade_ledger', 'tjtrade_matching'] LOOP
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN', role_name);
        END IF;

        -- Reject inherited privileges and SET ROLE paths instead of silently trusting an existing role.
        IF EXISTS (SELECT FROM pg_auth_members WHERE member = (SELECT oid FROM pg_roles WHERE rolname = role_name)) THEN
            RAISE EXCEPTION 'Role % has memberships; remove them before provisioning', role_name;
        END IF;
        EXECUTE format('ALTER ROLE %I NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS NOINHERIT', role_name);
        EXECUTE format('ALTER ROLE %I SET search_path = pg_catalog, public', role_name);
    END LOOP;
    ALTER ROLE tjtrade_migration SET search_path = public, pg_catalog;

    EXECUTE format('ALTER DATABASE %I OWNER TO tjtrade_migration', current_database());
    EXECUTE format('REVOKE ALL ON DATABASE %I FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching', current_database());
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO tjtrade_migration, tjtrade_user, tjtrade_ledger, tjtrade_matching', current_database());
    ALTER SCHEMA public OWNER TO tjtrade_migration;
    REVOKE ALL ON SCHEMA public FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;
    GRANT USAGE ON SCHEMA public TO tjtrade_user, tjtrade_ledger, tjtrade_matching;

    -- Adopt existing public objects without REASSIGN OWNED, which could affect other databases.
    FOR object IN SELECT c.oid::regclass AS name, c.relkind FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p', 'S', 'v', 'm')
    LOOP
        EXECUTE format('ALTER %s %s OWNER TO tjtrade_migration',
            CASE object.relkind WHEN 'S' THEN 'SEQUENCE' WHEN 'v' THEN 'VIEW'
                WHEN 'm' THEN 'MATERIALIZED VIEW' ELSE 'TABLE' END, object.name);
    END LOOP;
    FOR object IN SELECT p.oid::regprocedure AS name FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public'
    LOOP
        EXECUTE format('ALTER ROUTINE %s OWNER TO tjtrade_migration', object.name);
    END LOOP;
END $$;

-- Future migrations start with no implicit runtime access, including SECURITY DEFINER functions.
ALTER DEFAULT PRIVILEGES FOR ROLE tjtrade_migration REVOKE ALL ON TABLES FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;
ALTER DEFAULT PRIVILEGES FOR ROLE tjtrade_migration REVOKE ALL ON SEQUENCES FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;
ALTER DEFAULT PRIVILEGES FOR ROLE tjtrade_migration REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;
ALTER DEFAULT PRIVILEGES FOR ROLE tjtrade_migration IN SCHEMA public REVOKE ALL ON TABLES FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;
ALTER DEFAULT PRIVILEGES FOR ROLE tjtrade_migration IN SCHEMA public REVOKE ALL ON SEQUENCES FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;
ALTER DEFAULT PRIVILEGES FOR ROLE tjtrade_migration IN SCHEMA public REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;

REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM PUBLIC, tjtrade_user, tjtrade_ledger, tjtrade_matching;
COMMIT;
