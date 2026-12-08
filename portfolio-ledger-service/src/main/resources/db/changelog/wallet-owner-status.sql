--liquibase formatted sql

--changeset tjtrade:wallet_owner_status runInTransaction:true splitStatements:false
-- Preserve status-change serialization without granting ledger UPDATE on users.
CREATE FUNCTION wallet_owner_is_active(owner_id UUID) RETURNS BOOLEAN
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public AS $$
DECLARE owner_status TEXT;
BEGIN
    SELECT status INTO owner_status FROM public.users WHERE id = owner_id FOR SHARE;
    RETURN COALESCE(owner_status = 'ACTIVE', FALSE);
END $$;
REVOKE ALL ON FUNCTION wallet_owner_is_active(UUID) FROM PUBLIC;
