# Simulated wallet deposits and withdrawals

## Configuration and HTTP contract

Funding is an explicit simulator, disabled by default. Set `WALLET_SIMULATOR_ENABLED=true`
in the ledger environment to enable it. The authenticated user can add simulated funds
to their own wallet. This is not a payment provider integration.

- `POST /api/v1/wallets/{walletId}/simulated-deposits`
- `POST /api/v1/wallets/{walletId}/simulated-withdrawals`

Both requests contain only `operationId` (a client-generated UUID retained across retries)
and `amount` (for example `"12.34567890"`). The wallet comes from the path and the initiator
from the verified JWT subject. Unknown fields are rejected. No rounding is performed.
Only positive amounts below 10^20 with up to 8 significant fractional digits are supported.

HTTP 200 returns the recorded outcome, amount, type, initiator, completion time and wallet
snapshot. `APPLIED`, `INSUFFICIENT_FUNDS`, `BALANCE_LIMIT_EXCEEDED` and `USER_NOT_ACTIVE`
are terminal outcomes. A business rejection is a successful recording of a rejected command.
Use a new operation identity to request a new attempt after a rejection.

HTTP 400 means invalid input, 401 invalid authentication, 404 missing or foreign wallet,
409 conflicting operation parameters or database integrity conflict, 503 disabled simulator
or unavailable storage. Unexpected errors return 500. Errors use `application/problem+json`.

## Idempotent transaction

`WalletOperationService` validates commands and uses a READ COMMITTED transaction.
The current deployment shares PostgreSQL with identity. A shared lock on the user row
serializes new funding with changes to user status. A wallet row lock serializes changes
with withdrawals, deposits and reservation updates. User status must be ACTIVE for a new
operation. Authenticated owners can replay recorded outcomes after closure.

The wallet lock is acquired before inserting the history row, avoiding upgrades from
foreign-key key-share locks held by multiple concurrent operations on the same wallet.
`wallet_operation.operation_id` is globally unique. Registration uses INSERT ON CONFLICT
DO NOTHING. Replays compare wallet, initiator, source, type, currency and numeric amount.
Equivalent decimal scales compare equal. Changed parameters return 409.

New history rows begin PENDING inside the transaction. The conditional wallet UPDATE and
the final result UPDATE commit together. Exceptions roll back the registration and balance
change. A request can safely retry its operation identity after an uncertain HTTP response.
If the transaction committed, replay returns the persisted result. If it rolled back, the
retry registers the operation anew. PENDING is never a successful service result.

Withdrawals update only available funds with `available >= amount`. Deposits reject a
result reaching 10^20 before PostgreSQL numeric overflow. Locked funds are untouched.
Replays return the original snapshot, even after subsequent operations change the balance.
Read the wallet API separately for current balances. Insufficient funds remains rejected
after a later deposit. History references prohibit deletion of referenced wallets and users.

Every actual wallet balance change now produces a versioned snapshot through the PostgreSQL
wallet trigger and dedicated wallet balance Outbox. Kafka publication follows the SQL commit.
Idempotent replays and business rejections do not produce another balance event.
See WalletBalanceEvents.md for the event contract, recovery and delivery semantics.

## Legacy migration and external payments

The Gateway and ledger return 410 for all legacy account HTTP routes. Direct user-service
account routes return 404 after removal of AccountController. The user-service account
model, request DTOs, financial exceptions, service/repository implementation and Kafka
handlers have been removed. Its runtime jOOQ models cover users only.
The Gateway routes financial requests to the ledger wallet API. WalletApi.md describes the
authenticated client contract and same-wallet funding/reservation flow.
Legacy accounts are not wallet identifiers. The accounts table and its migrations remain
available for reconciliation; balances are not automatically copied.

For a future separate identity database, replace the shared user-row status lock with a
defined lifecycle protocol. Do not retain direct cross-service SQL access after that split.

A real withdrawal needs a provider workflow, reservation, submission and confirmation
states, provider idempotency and reconciliation. The synchronous simulator records only
an internal balance adjustment.

## Verification

`WalletOperationIT` uses disposable PostgreSQL to cover concurrent duplicate deposits and
withdrawals, conflicting parameters, distinct withdrawals, withdrawal versus reservation,
rejections, precision and range limits, ownership, closure and transactional rollback after
an injected result-write failure. `PlatformIT` exercises gateway and direct HTTP requests,
JWT protection, strict request validation and durable replay after a ledger JVM restart.
