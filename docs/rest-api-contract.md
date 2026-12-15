# REST API contract (initial)

Base path: `/api/v1`

All endpoints require an authenticated JWT. The customer identifier is read from the validated `customerId` claim; it is never accepted from a request parameter, body, or custom header.

## GET /accounts

Returns accounts belonging to the authenticated customer from the PostgreSQL projection.

Initial response: `200 OK` with an array of account summaries. An empty array is valid when no accounts have been synchronized yet. This endpoint does not fan out to ABS for every list request; initial/full synchronization is a separate process.

## GET /accounts/{accountId}

1. Validate UUID path parameter.
2. Find the account by both `account_id` and JWT `customerId`.
3. If present, return the local projection.
4. If absent, call ABS gRPC `GetAccountSnapshot`.
5. If ABS returns no account, return `404`.
6. If ABS returns an account owned by another customer, return the same `404`.
7. If owned by the authenticated customer, persist only if the incoming ABS version is newer, then return the projection.

ABS timeout/unavailability with no local record returns `503`. A local record may be served only with its synchronization timestamp and freshness explicitly represented.

## GET /accounts/{accountId}/balance

Uses the same ownership and missing-account rules. Balance fields are read from the local projection and are never calculated from transaction deltas in this service.

## Account balance response fields

- `accountId`
- `currency`
- `currentBalance`
- `availableBalance`
- `blockedAmount`
- `balanceVersion`
- `lastUpdatedAt`
- `dataSource` (initially `LOCAL_PROJECTION`)

The available balance is supplied by ABS. This service does not derive it as current balance minus blocked amount because ABS may apply additional product-specific rules.

## Error mapping

- `400` — malformed UUID or invalid request.
- `401` — missing/invalid authentication.
- `404` — account absent or not owned by authenticated customer.
- `503` — ABS unavailable and no local projection can satisfy the request.

This is the initial contract; exact DTOs and gRPC error mapping will be finalized alongside the ABS protobuf contract.
