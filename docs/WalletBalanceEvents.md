# Ledger wallet balance events

## Financial source and transaction

Ledger publishes wallet snapshots to `wallet.balance.events.v1`. Kafka keys are wallet UUIDs.
The obsolete `balance-events-topic` contract and user-service producer have been removed.
The risk balance listener and unused reservation Lua script have also been removed because
the application has no readers of their Redis balance keys. Redis remains the rate limiter.
Existing Redis balance keys remain until an explicit operational cleanup. This code no
longer reads or updates them.

The implementation is a Transactional Outbox with PostgreSQL triggers. Each wallet insert
creates a version-zero snapshot. Each actual change to available or locked increments
`wallet_version` and inserts a snapshot in `wallet_balance_outbox` in the same SQL transaction.
Failed statements and rolled-back transactions roll back both the version and event.
No-op updates, rejected funding requests and idempotent replays emit no new snapshot.

Triggers cover every current wallet writer, including reservation and the legacy ledger
settlement method. They avoid relying on each Java caller to remember a separate event write.
In a transaction with several updates to the same wallet, each actual change has a distinct
version. These are row-change snapshots, not a financial journal or trade settlement result.

The new migration installs its baseline snapshots and triggers atomically while holding an
exclusive wallet table lock. Existing amounts and timestamps are preserved. Deployment must
allow for writes to wait during this migration, including the snapshot backfill. It is not
a zero-downtime backfill for a large pre-existing production database.

User-service legacy account settlement/reservation code still requires a separate financial
cutover. It no longer publishes balance truth. No existing account balances are copied by
this migration.

## Contract

`WalletMessages.BalanceChanged` contains the following fields.

| Field | Meaning |
|---|---|
| eventId | UUID generated once when the Outbox row is inserted |
| eventType | WalletBalanceChanged |
| schemaVersion | 1 |
| walletId | Wallet identity and Kafka key |
| userId | Wallet owner |
| currency | Asset code |
| available | Exact decimal string with 8 fractional digits |
| locked | Exact decimal string with 8 fractional digits |
| walletVersion | Nonnegative, monotonically increasing wallet version |
| occurredAt | Time recorded in the Outbox row |

Available and locked are independent snapshot values. Total is their sum.
Numeric JSON values, unsupported schema versions, missing fields, duplicate properties
and unknown fields are rejected by the shared codec. The event identity and version
remain stable on publication retry. Initial snapshots for existing wallets use version zero.

## Publication

`WalletBalanceOutboxPublisher` and its scheduler publish this contract independently of
the OrderPlaced codec/writer/publisher. They reuse the existing SQL cursor coordinator and
stable transactional Kafka producer factory.

The SQL cursor stores the number of receipted snapshots. Its value N means wallet version N
is next to send. Version zero is therefore sent from a cursor initially at zero. Each attempt
locks the cursor with FOR UPDATE SKIP LOCKED, initializes the stable Kafka transactional ID
for this stream and wallet, then re-reads the cursor using the pinned SQL connection after
fencing. A lost session fails before it can send using stale ownership.

The publisher sends one event using a Kafka transaction, commits Kafka, and then saves the
SQL receipt and cursor together. A gap or a contradictory receipt blocks that wallet rather
than skipping data. Errors remain pending and the scheduler retries with bounded backoff.
Read this transactional stream with `isolation.level=read_committed`.

Delivery is at least once. If Kafka commits and SQL receipt persistence fails, the same
eventId and payload can be delivered again. Kafka fencing prevents an old producer generation
from committing after takeover. It does not remove committed duplicates across SQL retries.

## Snapshot consumer and recovery

A projection must atomically update only when the incoming wallet version is greater than
the stored one. Checking the version in Java before an unconditional SQL UPDATE has a race.
The following PostgreSQL example deliberately contains both the write and version condition.

```sql
INSERT INTO wallet_balance_projection
    (wallet_id, wallet_version, available, locked)
VALUES (:walletId, :walletVersion, :available, :locked)
ON CONFLICT (wallet_id) DO UPDATE
SET wallet_version = EXCLUDED.wallet_version,
    available = EXCLUDED.available,
    locked = EXCLUDED.locked
WHERE wallet_balance_projection.wallet_version < EXCLUDED.wallet_version;
```

Commit projection changes before acknowledging Kafka. Replays, duplicate events and older
versions then leave a newer snapshot intact. Version gaps can be acceptable for a latest
snapshot projection, because each event contains both balances in full.

There is currently no runtime balance projection. For a future rebuild, replay retained
events with the same version guard or bootstrap from a consistent ledger snapshot including
wallet_version, then catch up from retained Kafka/Outbox data. Retention and bootstrap offsets
must be coordinated before enabling pruning. Outbox rows are not deleted by this change.
Spending authority stays with conditional ledger SQL, regardless of projection freshness.

## Build and verification

The migration remains the schema source. Offline jOOQ codegen replays its table DDL and
omits only the explicit table lock and the marked PostgreSQL PL/pgSQL trigger block from
the derived target/schema.sql. PostgreSQL execution and trigger behavior are tested with
Testcontainers. The original migration file is protected by the migration fingerprint list.

Tests cover baseline migration and repeated Liquibase execution, immutable version management,
no-op writes, rollback, event-write failure, idempotent funding, reservation, Kafka failure,
SQL receipt failure after broker commit, producer fencing, SQL session loss and concurrent
publication. A disposable projection test verifies that older and duplicate snapshots do
not replace a newer snapshot. PlatformIT exercises HTTP funding through the gateway and
observes the resulting snapshots published by the real ledger scheduler.
