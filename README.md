# Account Balance Service

Read-only account and balance projection for the DBO platform.

## Architecture decisions

- ABS is the only source of truth for accounts and balances.
- Kafka carries account and balance state-change events from ABS.
- gRPC is used for initial snapshot loading, lookup of a missing account, and reconciliation.
- PostgreSQL stores a local, versioned projection; it is not the system of record.
- Redis is intentionally excluded from the first implementation.
- Customer ownership is derived from the authenticated JWT claim `customerId`. A caller-supplied header or request field is never trusted for ownership.

## Read API

- `GET /api/v1/accounts` — list the authenticated customer's accounts.
- `GET /api/v1/accounts/{accountId}` — read the local projection; on a PostgreSQL miss, fetch a snapshot from ABS over gRPC, verify ownership, persist, and return it.
- `GET /api/v1/accounts/{accountId}/balance` — read the local balance projection; if the account is unknown, resolve it through ABS over gRPC.

A gRPC fallback must verify the ABS owner against the JWT customer ID. Return 404 for both unknown and foreign accounts to avoid disclosing account existence.

## Synchronization

- Kafka events contain complete state snapshots, not balance deltas.
- Kafka message key is `accountId`, preserving per-account ordering within a partition.
- Account metadata and balance have independent ABS versions.
- Projection updates and processed-event idempotency records are committed in one PostgreSQL transaction.
- Older or duplicate versions never overwrite newer projection state.
- Initial snapshot loading must use an ABS-provided watermark/snapshot token so concurrent Kafka events can be reconciled without gaps. The exact protocol is subject to the ABS gRPC contract.
- Reconciliation compares ABS versions with local versions and never blindly overwrites a newer projection.

## Initial scope

This service is read-only. Account opening, transfers, deposits, withdrawals, and balance mutations remain outside this service and are owned by ABS-backed banking workflows.


## Database configuration

The service uses the dedicated database provisioned by `bank-dbo/infra`:

- Database: `account_balance_db`
- Database role: `account_balance_user`
- Password environment variable: `ACCOUNT_BALANCE_DB_PASSWORD`
- Container JDBC host: `postgres`, port `5432`

The password value is not committed to this repository. It must be supplied through the local `.env` file consumed by the infrastructure Compose stack.

## Current implementation status

- Initial account and balance projection schema.
- Kafka processed-event and synchronization-state schema.
- JPA projection entities and repositories.
- Read-only customer-scoped REST endpoints backed by PostgreSQL.
- JWT `customerId` claim is used for ownership filtering.

The gRPC fallback for missing accounts and Kafka event consumers are planned next. Until those components are implemented, REST endpoints read only the local projection.
