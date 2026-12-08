-- psql reads secrets from its environment, never from command-line arguments or tracked literals.
\getenv migration_password TJTRADE_MIGRATION_PASSWORD
\getenv user_password USER_DB_PASSWORD
\getenv ledger_password LEDGER_DB_PASSWORD
\getenv matching_password MATCHING_DB_PASSWORD
BEGIN;
SET LOCAL password_encryption = 'scram-sha-256';
ALTER ROLE tjtrade_migration LOGIN PASSWORD :'migration_password';
ALTER ROLE tjtrade_user LOGIN PASSWORD :'user_password';
ALTER ROLE tjtrade_ledger LOGIN PASSWORD :'ledger_password';
ALTER ROLE tjtrade_matching LOGIN PASSWORD :'matching_password';
COMMIT;
