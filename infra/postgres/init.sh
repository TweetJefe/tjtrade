#!/bin/sh
set -eu

: "${TJTRADE_MIGRATION_PASSWORD:?Migration password is required}"
: "${USER_DB_PASSWORD:?User-service database password is required}"
: "${LEDGER_DB_PASSWORD:?Ledger database password is required}"
: "${MATCHING_DB_PASSWORD:?Matching database password is required}"

# The official image invokes this on an empty volume. Re-run explicitly during an existing-volume cutover.
psql --no-psqlrc --set ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
    --file /opt/tjtrade/postgres/bootstrap.sql \
    --file /opt/tjtrade/postgres/passwords.sql
