# ABS point account-state lookup gRPC contract

This is the DBO-side Protobuf contract. The ABS server is external to this repository and must implement the matching RPC.

## RPC

- Service: `dbo.account.v1.AccountStateLookupService`
- Method: `GetAccountState`
- Request: `account_id`, `customer_id` (UUID strings)
- Response: one consistent point-in-time account state.

The source schema is `src/main/proto/account_state_lookup.proto`. Maven generates the Java messages and blocking client stub from this file.

## DBO client configuration

The endpoint and outbound concurrency are configured through environment variables:

- `ABS_GRPC_HOST` — ABS gRPC host (Compose development default: `host.docker.internal`).
- `ABS_GRPC_PORT` — ABS gRPC port (default: `9090`).
- `ABS_GRPC_PLAINTEXT` — use plaintext transport (default: `true` for local development; set to `false` when ABS is exposed with TLS).
- `ABS_GRPC_DEADLINE` — per-call deadline (default: `2s`).
- `ABS_GRPC_MAX_CONCURRENT_CALLS` — maximum number of simultaneous ABS-backed point lookup flows (RPC plus projection persistence) per DBO service instance (default: `3`). Calls arriving after this limit is reached are rejected immediately with HTTP `503`; they do not wait in an unbounded queue.

The gRPC deadline bounds only the remote ABS call. The complete REST request also includes projection reads and, on a cache miss, a PostgreSQL write. REST clients should allow more than the gRPC deadline (a starting value of `5s` is reasonable, then tune from observed latency). The service uses Spring graceful shutdown with a `10s` drain window; the ABS channel is closed after the web server has stopped accepting requests and drained active requests.

The DBO Compose service forwards these variables to `account-balance-service`.

## Correlation metadata

For a point lookup initiated by an HTTP request, DBO forwards the request's `X-Correlation-Id` to ABS as the gRPC ASCII metadata key `x-correlation-id`. The value is taken from the current Micrometer Baggage context; DBO does not generate a second ID for the gRPC call. If no correlation ID is present (for example, an internal call without an HTTP request context), the metadata is omitted.

The ABS gRPC server may read this metadata value and include it in its own structured logs. The ABS implementation is external to this repository; this contract documents the DBO-side propagation requirement.


## Authorization and lookup semantics

ABS must verify that the requested account belongs to the supplied customer. It must return gRPC `NOT_FOUND` both when the account does not exist and when it belongs to another customer; it must not disclose whether a foreign account exists.

The RPC is read-only. It does not create holds, change account state, reserve money, or perform any financial operation.

## Response requirements

The response must include:

- `source_system=ABS`;
- the exact requested `account_id` and `customer_id`;
- account number mask, account type, currency, status and optional lifecycle timestamps;
- `account_version`, `balance_version`, and `restrictions_version`;
- `occurred_at`, representing the point-in-time state timestamp;
- for a non-deleted account, a complete balance snapshot and the complete active restrictions set;
- for a deleted account, `deleted=true`, a non-null `deleted_at`, no balance message and an empty restrictions list.

All three versions are non-negative and use the same independent version domains as the Kafka contracts. The response must represent a consistent state: ABS must not combine account metadata from one read point with balance or restrictions from an unrelated later/earlier read point. Versions and values must match the state that ABS publishes through Kafka.

Monetary values are plain decimal strings, without exponent notation, with at most four fractional digits and at most fifteen integer digits, matching `NUMERIC(19,4)`. DBO does not derive `available_balance` or `blocked_amount`.

Restriction IDs are UUID strings. Each restriction includes type, reason code, optional description, and start timestamp. The list is the complete set of currently active restrictions, not a delta.

A deleted account is returned as a tombstone while ABS retains the account identity/version. The account ID is terminal and must never be reused.

## Error handling and retry policy

- `NOT_FOUND`: account is unknown or not owned by the supplied customer; DBO returns HTTP 404. Do not retry.
- `UNAVAILABLE` / `DEADLINE_EXCEEDED`: ABS lookup is temporarily unavailable; DBO returns HTTP 503. The REST caller may retry the request.
- Other unexpected gRPC failures are mapped by DBO to HTTP 502.
- Invalid ABS payloads (including malformed or out-of-range Protobuf timestamps), same-version/different-payload conflicts, an ownership mismatch between the response and an existing local account row, and attempts to resurrect a deleted account are treated as upstream contract violations and return HTTP 502. The response is not persisted.
- DBO performs one bounded gRPC call per REST request, using the configured deadline. It does not run an automatic in-request retry loop. This keeps request latency bounded and leaves retry timing to the REST caller.
- A process-local semaphore limits simultaneous outbound ABS calls to `ABS_GRPC_MAX_CONCURRENT_CALLS`. If all permits are occupied, DBO immediately returns HTTP `503` without opening another RPC. The permit is always released after success or failure. This is a per-instance bulkhead, not a global cluster-wide limit; the default of 3 leaves room in the default 10-connection Hikari pool for Kafka projection consumers, snapshot consumers during rebuild, REST reads and control-plane operations. During a rebuild, up to two live-generation consumers and two snapshot consumers may be active alongside ABS point lookups; keeping the lookup limit at 3 avoids allowing those flows alone to occupy the entire pool. Tune both values together for the actual deployment.
- The projection write is one PostgreSQL transaction. If validation or persistence fails, the transaction is rolled back; no partial account, balance, or restrictions state is committed.
- A repeated REST request is safe: the independent account, balance, and restrictions versions prevent older data from replacing newer projection state, and same-version payload conflicts are rejected.


## DBO persistence behavior

DBO validates the response, checks the customer ID against the JWT claim, then upserts account, balance and restrictions into the active projection in one PostgreSQL transaction. Version checks are independent: older domains are ignored, same-version/different-payload responses are consistency conflicts, and higher versions replace the corresponding projection state.

The write uses the same per-account PostgreSQL transaction advisory lock as all live Kafka projection handlers. The lock key is derived from `generationId + accountId` and is held until the surrounding database transaction commits or rolls back. Each writer acquires the lock before reading the current account row and its versioned projections.

This serializes concurrent gRPC and Kafka writes for the same account within one projection generation. Version checks are performed after acquiring the lock and reading the latest committed state:

- If gRPC writes balance version 10 first, a subsequent Kafka event with version 11 replaces it.
- If Kafka writes version 11 first, a subsequent gRPC response with version 10 is ignored for the balance domain.
- Account, balance, and restrictions versions are compared independently. A response may update one domain while being stale in another.
- Different accounts and different projection generations use different locks and can be processed concurrently.

The lock does not replace version checks; it makes the read-check-write sequence atomic relative to the other projection writers.

PostgreSQL lock waits are bounded by `app.database.lock-timeout` (`DATABASE_LOCK_TIMEOUT`, default `2s`). The setting is applied transaction-locally with `SET LOCAL` semantics, so it is automatically cleared on commit or rollback and cannot leak through the Hikari connection pool. If the control-row, account-row, or advisory lock cannot be acquired within that interval, DBO returns HTTP `503` and the caller may retry. The lock timeout does not cancel the ABS RPC; it is applied only after the response arrives, inside the projection persistence transaction.

For gRPC persistence, the active-generation control row is acquired with a shared pessimistic read lock, not an exclusive write lock. Concurrent point lookups can therefore persist different accounts in parallel. Generation activation and other control-plane transitions acquire an exclusive lock on the same row, so they wait for in-flight gRPC persistence transactions to finish; a lookup that arrives after activation detects the changed generation and returns HTTP 503. The per-account advisory lock still serializes writes for the same account.

Concurrent REST requests for the same account may issue duplicate read-only ABS RPCs before either response is persisted. This is safe because the projection writer serializes the writes by account and applies independent version checks. It may add avoidable ABS load under a burst; cross-instance request coalescing is intentionally not implemented in this phase and should be considered only if production metrics show it is necessary.

The single-account REST query methods do not declare a service-level transaction. This is intentional: the ABS network call must not hold a DBO database transaction or checked-out connection while waiting on the remote deadline. Each Spring Data repository operation uses its own short-lived repository transaction; the gRPC call occurs between repository operations, and the actual projection upsert is performed separately in its own transaction after the gRPC response arrives. The account list endpoint remains a read-only transaction because it never calls ABS. These query methods must not be wrapped by a transactional caller; if they are reused from transactional application flows in the future, move the remote lookup outside that transaction explicitly.

The lookup does not write processed-event records and does not advance Kafka offsets, snapshot offsets, partition progress, or catch-up watermarks. The next full Kafka snapshot remains responsible for rebuilding every account in a new projection generation.

The account list endpoint is projection-only; it does not fan out gRPC requests.
