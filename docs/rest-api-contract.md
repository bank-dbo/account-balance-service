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

## Planned ABS gRPC fallback

The current REST implementation reads only the local projection. The gRPC lookup for an account missing from PostgreSQL will be added together with the ABS Protobuf contract. When implemented, it must verify the ABS owner against the JWT customer ID before persisting or returning the snapshot.

## Error mapping

- `400` — malformed UUID or invalid request.
- `401` — missing/invalid authentication.
- `403` — authenticated token lacks a valid `customerId` claim.
- `404` — account absent, foreign, or balance projection absent.
- `503` — active projection is not synchronized, its generation is degraded/unavailable, or (after the planned gRPC fallback is implemented) ABS is unavailable.
