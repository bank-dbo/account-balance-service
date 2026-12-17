# REST API contract

Base path: `/api/v1`

All endpoints require an authenticated JWT. The customer identifier is read from the validated `customerId` claim; it is never accepted from a request parameter, body, or custom header.

## GET /accounts

Returns accounts belonging to the authenticated customer from the PostgreSQL projection. An empty array is valid when no accounts have been synchronized yet.

## GET /accounts/{accountId}

Returns an account only when both `account_id` and JWT `customerId` match the local projection. The response includes the currently active `restrictions` array. Unknown and foreign accounts both return `404` to avoid disclosing account existence.

## GET /accounts/{accountId}/restrictions

Returns the currently active restrictions for an account owned by the authenticated customer. An empty array means that no active restrictions are present. Unknown and foreign accounts both return `404`. Lifted restrictions are not retained in this projection and are not returned; their history remains the responsibility of ABS or a dedicated audit service.

Each restriction contains `restrictionId`, `restrictionType`, `reasonCode`, optional `description`, and `startedAt`.

## GET /accounts/{accountId}/balance

Returns the balance projection for an account owned by the authenticated customer. Unknown account or missing balance projection returns `404`.

## Account response fields

The account response includes the existing account fields and:

- `restrictions` — an array of currently active restrictions, with the same shape as the dedicated restrictions endpoint.

The account list retrieves restrictions in bulk to avoid one database query per account.

## Account balance response fields

- `accountId`
- `currency`
- `currentBalance`
- `availableBalance`
- `blockedAmount`
- `balanceVersion`
- `lastUpdatedAt`
- `dataSource` (currently `LOCAL_PROJECTION`)

The available balance is supplied by ABS. This service does not derive it as current balance minus blocked amount.

## ABS gRPC fallback for a missing account

For the single-account, balance, and restrictions endpoints, DBO first checks the active healthy PostgreSQL projection. If the account ID is absent entirely, DBO calls ABS `AccountStateLookupService/GetAccountState` over gRPC with both `accountId` and the JWT-derived `customerId`.

ABS must verify ownership and return `NOT_FOUND` for both unknown and foreign accounts. DBO independently verifies that the response contains the requested account and customer IDs. A valid response contains one consistent point-in-time state: account metadata, all three independent versions, balance, and the complete active restrictions set.

DBO persists the returned state in the active generation in one transaction. Kafka remains the primary update channel; the gRPC lookup does not publish Kafka messages, mark Kafka events as processed, or advance snapshot/catch-up offsets. The account list endpoint never performs one gRPC request per account.

If the account is already present locally (including a deleted tombstone or a row belonging to another customer), DBO does not call ABS. A missing account can be point-loaded only when the active projection is healthy and its initial snapshot is fully validated. A generation switch during the remote call causes the request to fail with `503`; the next request can use the new active generation.

## Error mapping

- `400` — malformed UUID or invalid request.
- `401` — missing/invalid authentication.
- `403` — authenticated token lacks a valid `customerId` claim.
- `404` — account absent, foreign, or balance projection absent.
- `503` — active projection is not synchronized or is degraded/unavailable; Kafka is unavailable and projection freshness cannot be guaranteed; PostgreSQL is temporarily unavailable or a transient database lock cannot be acquired; ABS is unavailable or the configured outbound gRPC concurrency limit is exhausted.

## Request timeout and shutdown behavior

A point lookup may wait up to the configured ABS gRPC deadline (default `2s`) and then perform a PostgreSQL projection write. REST clients should therefore use an HTTP response timeout greater than the gRPC deadline; `5s` or more is a reasonable starting value, subject to measured database latency. The gRPC deadline bounds only the outbound ABS call, not the complete REST request. The service does not impose a separate hard timeout on all REST processing.

The embedded web server uses graceful shutdown. On `SIGTERM`, it stops accepting new requests and waits up to `spring.lifecycle.timeout-per-shutdown-phase` (configured to `10s`) for active requests to finish. The ABS gRPC channel is closed during Spring bean destruction after the web server has drained requests.
