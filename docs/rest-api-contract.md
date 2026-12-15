# REST API contract

Base path: `/api/v1`

All endpoints require an authenticated JWT. The customer identifier is read from the validated `customerId` claim; it is never accepted from a request parameter, body, or custom header.

## GET /accounts

Returns accounts belonging to the authenticated customer from the PostgreSQL projection. An empty array is valid when no accounts have been synchronized yet.

## GET /accounts/{accountId}

Returns an account only when both `account_id` and JWT `customerId` match the local projection. Unknown and foreign accounts both return `404` to avoid disclosing account existence.

## GET /accounts/{accountId}/balance

Returns the balance projection for an account owned by the authenticated customer. Unknown account or missing balance projection returns `404`.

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
- `503` — reserved for ABS unavailable after gRPC fallback is implemented.
