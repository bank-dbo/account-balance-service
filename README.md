# Account Balance Service

Read-only account and balance projection for the DBO channel. The ABS is the system of record; this service stores a local PostgreSQL projection and serves customer-scoped read APIs.

## Architecture

- PostgreSQL stores generation-scoped account and balance projections.
- Kafka carries live account-state changes from ABS to DBO.
- Debezium + transactional outbox is the expected ABS-side publication mechanism for live changes. ABS implementation is outside this repository.
- Initial load and full rebuild use a dedicated Kafka snapshot stream. DBO creates a snapshot request; ABS publishes snapshot data and a control manifest.
- If ABS does not acknowledge a published request with `SNAPSHOT_STARTED` before the configured response timeout, DBO republishes the same request ID. ABS must therefore implement request idempotency as described in the snapshot contract.
- Snapshot data and control are separate topics. DBO does not rely on their arrival order: it validates per-partition end offsets, record counts and SHA-256 chain checksums from the manifest.
- A new projection generation is built alongside the active generation. Once the snapshot is validated and live Kafka processing catches up, DBO stops both generation consumers, compares their persisted live offsets and atomically switches the active-generation pointer in PostgreSQL.
- Redis is not used. gRPC is used only for a point lookup when a requested account is completely absent from the local projection; Kafka remains the primary update channel.

See [Kafka snapshot contract](docs/snapshot-kafka-contract.md) and [REST API contract](docs/rest-api-contract.md).

## Kafka topics

| Topic | Direction | Purpose |
|---|---|---|
| `account-state-updates` | ABS → DBO | Live full-state account and balance events |
| `account-state-snapshot-requests` | DBO → ABS | Initial snapshot / rebuild requests |
| `account-state-snapshot-data` | ABS → DBO | Full account-state snapshot records |
| `account-state-snapshot-control` | ABS → DBO | Snapshot started/completed/failed messages and manifest |
| `account-state-updates.DLT` | DBO internal | Quarantined live-event failures |

The live and snapshot-data record key is `accountId`; request and control keys are `requestId`. Snapshot-data records contain the account and balance state together. The ABS side must preserve request idempotency and publish a completion manifest only after all snapshot-data sends have been acknowledged. The DLT topic must have the same partition count as the live topic. The snapshot-data topic must use `cleanup.policy=delete` and retain records long enough for every active or building generation to finish or resume its import. All topics must exist before the service starts.

### Live event contract

The live topic accepts two full-state event types:

- `ACCOUNT_SNAPSHOT`: `eventType`, stable `eventId`, `sourceSystem=ABS`, `accountId`, `customerId`, masked account number, account type, currency, status, opened/closed timestamps, `deleted`, `deletedAt`, `accountVersion` and `occurredAt`.
- `BALANCE_SNAPSHOT`: `eventType`, stable `eventId`, `sourceSystem=ABS`, `accountId`, `currentBalance`, `availableBalance`, `blockedAmount`, `balanceVersion` and `occurredAt`.

All three live balance amounts must be plain decimal strings (not JSON numbers or exponent notation), with no more than four fractional digits and at most fifteen integer digits, matching PostgreSQL `NUMERIC(19,4)`. Snapshot balance amounts follow the same wire format.

Every live record key must exactly match the UUID in its `accountId` payload field. Account and balance versions are independent monotonic version domains. `eventId` must be globally unique per logical event across both event types, and repeated delivery of the same logical event must retain its `eventId`. A higher version replaces the corresponding projection; a lower version is stale and ignored. Different payloads for the same version are treated as inconsistent source data and sent through the normal retry/DLT path.


**Initial event ordering is an ABS publication responsibility.** When an account first appears in the live stream, ABS must publish its `ACCOUNT_SNAPSHOT` before any `BALANCE_SNAPSHOT` or `ACCOUNT_RESTRICTIONS_SNAPSHOT` for that account. All records for one account use `accountId` as the Kafka key, preserving their append order within the partition. DBO does not reorder or buffer events and does not call the ABS gRPC lookup to repair a missing-account dependency during Kafka consumption. If a balance or restrictions event is consumed before its account exists in the projection, DBO treats this as a processing failure and applies the configured retry/DLT policy. The original event is retained for operator investigation and replay/repair after the source-side ordering issue is addressed. DBO detects and contains the contract violation; it cannot guarantee or enforce the order in which ABS publishes records.

Account deletion is a versioned `ACCOUNT_SNAPSHOT` tombstone: `deleted=true` requires `deletedAt`, while a non-deleted account uses `deleted=false` and `deletedAt=null`. DBO retains the tombstone in PostgreSQL to prevent stale events from recreating the account, but excludes deleted accounts from customer-facing read APIs.

## Projection lifecycle

1. On startup, DBO starts the live consumer and requests the initial snapshot for the seeded generation if it has not completed.
2. For a rebuild, DBO creates a building generation and publishes a new snapshot request.
3. DBO captures topic start offsets and ensures the live, snapshot-data and snapshot-control consumers are assigned and seeked before publishing the request.
4. Snapshot data is applied transactionally with event deduplication, per-partition progress, record count and rolling checksum.
5. The control manifest is validated against the consumed snapshot records. A completed control message alone does not mean snapshot loading is complete.
6. The building generation consumes live events from its captured live start offsets and catches up while the active generation continues serving reads.
   Kafka offsets are not assumed to be contiguous. After an empty poll, the live consumer persists its actual consumer position per partition; it skips this checkpoint while that partition has a record in retry. This safely advances over offset gaps only after the preceding records have completed. Catch-up also verifies the persisted partition set and Kafka topic UUID against metadata, and checks that required history has not expired. If partition topology changes during a rebuild, the building generation is failed and its consumers are cleaned up; it cannot be activated. The active generation is independently marked degraded because its checkpoints no longer cover the current topic topology, so REST reads return 503 until a new full snapshot is activated. The active consistency monitor additionally verifies the durable next offset against both earliest and latest Kafka offsets. If the topic is deleted and recreated under the same name—even with the same partition count—the changed topic UUID degrades the active generation and requires a fresh full snapshot; offsets are never silently reset.
7. Activation pauses both generation consumers, waits for in-flight processing, verifies the building generation is not behind the active generation in any live partition, and switches the active pointer in one database transaction.

8. If activation fails before the transaction commits, the previous active consumer is resumed. If the commit succeeded, startup and recovery use the new active pointer from PostgreSQL.

For live-topic checkpoints, transient processing failures and unresolved DLT incidents are tracked separately. A successful later record may clear a transient retry flag, but it cannot clear an unresolved DLT flag. The DLT flag is set only after the DLT publish and failure-record transaction succeed; it is restored from PostgreSQL when partitions are assigned after restart. Projection progress updates are clamped to the earliest unresolved DLT offset, so a later successful event cannot move the durable cursor past a failed record. On assignment, the consumer seeks to the earlier of the persisted cursor and the earliest unresolved DLT offset. After a DLT replay commits, the cursor advances beyond that resolved record but is still clamped before the next unresolved DLT record.

There is no ABS cutover-barrier RPC in this design. The generation overlap and final A/B Kafka-position comparison are the DBO-side cutover mechanism. This does not claim a globally atomic snapshot of the ABS database; it provides a validated snapshot followed by live-event catch-up.

## Distributed tracing and request correlation

The service uses the same Micrometer Tracing and OpenTelemetry approach as `customer-profile-service`. It exports traces to the Tempo OTLP HTTP endpoint configured by `MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT` (Docker Compose uses `http://tempo:4318/v1/traces`). Trace sampling is set to 100% in the local DBO environment; OTLP metrics export remains disabled because Prometheus scrapes the Actuator endpoint.

API Gateway creates or validates the `X-Correlation-Id` request header, forwards it to downstream services and returns it in the response. Account Balance Service validates the same header, reuses an existing baggage value when present, otherwise generates a UUID, and places it in Micrometer tracing baggage for the request scope. The `correlationId` baggage field is also correlated into MDC. W3C trace context is propagated independently of the business correlation ID.

HTTP access logs use the same structured fields as `customer-profile-service`: normalized route, status, duration, `trace_id`, `span_id`, `correlation_id` and `error_type`. Spring Kafka observations are enabled for producer sends and for all managed live, snapshot-data and snapshot-control listener containers, with the shared Micrometer `ObservationRegistry`; this allows trace context to flow through Kafka headers. JDBC calls are instrumented using the same datasource Micrometer/OpenTelemetry libraries as `customer-profile-service`. HTTP server request histograms are enabled for Prometheus.

## REST API

- `GET /api/v1/accounts`
- `GET /api/v1/accounts/{accountId}`
- `GET /api/v1/accounts/{accountId}/balance`

Customer ownership is derived from the JWT `customerId` claim. The API does not accept a customer identifier from a request header or query parameter. Unknown and foreign accounts return the same not-found response.

Balances are read from the local projection. `currentBalance` and `availableBalance` are supplied independently by ABS; the DBO service does not derive one from the other.

## Configuration

Required environment variable:

- `ACCOUNT_BALANCE_DB_PASSWORD` — PostgreSQL password. Keep it in the local environment or an untracked `.env` file; do not commit secrets.

Common overrides:

- `SPRING_DATASOURCE_URL` (default `jdbc:postgresql://localhost:5432/account_balance_db`)
- `SPRING_DATASOURCE_USERNAME` (default `account_balance_user`)
- `SPRING_KAFKA_BOOTSTRAP_SERVERS` (default `localhost:29092`)
- `SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_ISSUER_URI`
- `SPRING_SECURITY_OAUTH2_RESOURCESERVER_JWT_JWK_SET_URI`
- `ACCOUNT_STATE_UPDATES_TOPIC`
- `ACCOUNT_STATE_UPDATES_DLT_TOPIC`
- `ACCOUNT_STATE_SNAPSHOT_REQUESTS_TOPIC`
- `ACCOUNT_STATE_SNAPSHOT_DATA_TOPIC`
- `ACCOUNT_STATE_SNAPSHOT_CONTROL_TOPIC`
- `ACCOUNT_STATE_SNAPSHOT_RESPONSE_TIMEOUT` (default `2m`) and `ACCOUNT_STATE_SNAPSHOT_RESPONSE_CHECK_INTERVAL` (default `30000` ms)
- `ACCOUNT_STATE_SNAPSHOT_VALIDATION_CHECK_INTERVAL` (default `1000` ms)
- `ACCOUNT_STATE_KAFKA_HEALTH_CHECK_TIMEOUT` (default `2s`) and `ACCOUNT_STATE_KAFKA_HEALTH_CHECK_INTERVAL` (default `5000` ms)
- `ACCOUNT_STATE_KAFKA_LAG_MEASUREMENT_MAX_AGE` (default `30s`)
- `ACCOUNT_STATE_KAFKA_CONSUMER_STALL_TIMEOUT` (default `30s`)
- `ACCOUNT_STATE_KAFKA_CONSUMER_PROCESSING_TIMEOUT` (default `4m`)
- `ACCOUNT_STATE_KAFKA_CONSUMER_REBALANCE_GRACE` (default `60s`)
- `ACCOUNT_STATE_KAFKA_MAX_POLL_INTERVAL_MS` (default `600000`, 10 minutes)
- `ACCOUNT_STATE_KAFKA_MAX_POLL_RECORDS` (default `1`)

The service listens on port `8282`. Actuator exposes health, info and Prometheus metrics. Readiness includes the active projection, Kafka broker connectivity and a successful recent lag measurement. If Kafka is unavailable, or the lag measurement is unavailable/stale, readiness returns HTTP 503 and REST account reads also return HTTP 503 because projection freshness can no longer be guaranteed. Broker connectivity is checked every five seconds with a two-second timeout; lag is measured every five seconds and must be no older than 30 seconds by default. These checks are cached; the request path does not make a network call to Kafka. Liveness remains independent, so the process is not restarted solely because Kafka is temporarily unavailable. Kafka consumers remain running and rely on the Kafka client reconnect loop; after reconnection they resume from durable PostgreSQL progress. REST reads remain blocked until a fresh lag measurement succeeds and the active projection is healthy.

## Data ownership and correctness

- ABS is the source of truth; DBO never writes account or balance state back to ABS.
- Account and balance versions are independent and stale versions are ignored.
- Processed-event deduplication and projection updates are committed in the same PostgreSQL transaction.
- Account deletion is represented by a versioned tombstone so stale events cannot resurrect an account.
- Snapshot import fails closed: invalid records are not skipped to allow a partial generation to activate.
- Kafka retention must preserve snapshot data until DBO has completed validation and recovery is possible.
- Only one ABS snapshot export may write to the shared snapshot-data topic at a time unless the contract is extended to isolate exports.

## Operations

Admin endpoints for projection-generation lifecycle are internal and require the `SCOPE_projection.admin` authority.

DLT operations:
- `GET /internal/api/v1/projection-generations/{generationId}/dlt-failures` lists unresolved failures for one generation, including the preserved original key, payload and headers.
- `POST /internal/api/v1/projection-generations/{generationId}/dlt-failures/replay` replays one stored JSON event. The request body contains `topic`, `partition` and `offset` from the original live Kafka record.
- Replay is generation-scoped and uses the normal account projection consumer. The projection update, processed-event deduplication, partition progress and DLT resolution are committed in one PostgreSQL transaction.
- An earlier unresolved failure in the same topic partition must be replayed first. This preserves partition order for dependent account/balance events.
- Replay is allowed for `ACTIVE` and for generations in `BUILDING`, `SNAPSHOT_REQUESTED`, `SNAPSHOT_LOADING`, `SNAPSHOT_VALIDATING`, `CATCHING_UP` or `READY_TO_ACTIVATE`. A successful replay marks the failure `RESOLVED`; a processing exception rolls back both the projection change and the resolution.
- Binary/deserialization-failure payloads are not automatically replayed by this endpoint. They remain unresolved and require an audited repair.
- `POST /internal/api/v1/projection-generations/{generationId}/dlt-failures/repair` accepts the original Kafka position, replacement key/payload and mandatory repair reason. The operator identity is taken from the authenticated security context, not from the request.
- Every repair attempt is stored in `projection_generation_dlt_repair` with its replacement data, reason, operator, timestamp and outcome. The original DLT payload/key are never overwritten.
- A successful repair applies the corrected event through the normal projection consumer and marks both the DLT failure and audit attempt as resolved/applied in the same transaction. A failed attempt remains in the audit history with status `FAILED`, while the original DLT failure stays unresolved.
- `GET /internal/api/v1/projection-generations/{generationId}/dlt-repairs` returns the repair history. These endpoints require `SCOPE_projection.admin`.
- The repaired Kafka key must match the event's `accountId`; the corrected payload must be a JSON object and pass normal domain validation during replay.

A DLT failure is recorded only after Kafka confirms publication to the DLT topic. DLT publication is at-least-once; duplicate publications for an already resolved source position do not reopen the incident.

An unresolved DLT failure blocks a building generation from becoming ready. Activation also requires the building generation health status to be `HEALTHY`. If the affected generation is active, it remains the read-serving generation but is marked `DEGRADED`; the readiness health group reports HTTP 503 while liveness remains unaffected. Successful replay restores `HEALTHY` only after all DLT failures for that generation are resolved and only when the health reason is DLT-related. An independent degradation reason is not cleared by DLT recovery. The generation admin status endpoint exposes `healthStatus` and `healthReason` separately from the lifecycle `status`.

Kafka consumers use Spring Kafka's container-pausing backoff handler for processing retries. Classified PostgreSQL availability failures on the live projection stream (JDBC SQLState class `08` and PostgreSQL `57P01`, `57P02`, `57P03`; if SQLState is absent, `SQLTransientConnectionException` and `SQLRecoverableException`) pause the affected generation container for unlimited retries with exponential backoff: a five-second initial interval, doubling up to 60 seconds, with up to 20% random jitter (the final interval is capped at 60 seconds). Snapshot-data and snapshot-control containers retain their existing one-second unlimited retry policy. Paused consumers continue polling to maintain group membership, and failed records remain unacknowledged until their PostgreSQL transaction succeeds. This pauses only the affected listener containers, not the application or unrelated consumers.

Build and runtime verification are intentionally not run as part of repository editing.


## Active projection lag guardrail

The service monitors durable Kafka offsets for the active projection every five seconds. If any live partition has an offset distance greater than 1,000 from the Kafka end offset, the active projection becomes `DEGRADED` and REST reads return HTTP 503. It automatically returns to `HEALTHY` after lag falls below the threshold only when no unresolved DLT incidents or stronger integrity failures remain.

Prometheus metrics:

- `account_balance_kafka_consumer_lag` — lag per topic partition.
- `account_balance_kafka_consumer_lag_records` — total active projection offset distance.
- `account_balance_kafka_consumer_lag_threshold` — configured maximum lag per partition.
- `account_balance_kafka_consumer_lag_measurement_available` — `1` when the latest lag measurement completed successfully, otherwise `0`.
- `account_balance_kafka_consumer_lag_measurement_last_success_timestamp` — Unix timestamp (seconds) of the last successful lag measurement.

A separate Grafana alert fires if measurement availability is `0` or the last successful measurement is older than 30 seconds. A missing/stale measurement does not overwrite the generation's health reason, but it does make the projection health/readiness indicator degraded and blocks REST reads until measurement recovers.

The threshold is configurable per partition with `ACCOUNT_STATE_KAFKA_MAX_LAG_RECORDS` (default `1000`). Monitoring interval, Kafka AdminClient timeout and maximum measurement age are configurable with `ACCOUNT_STATE_KAFKA_LAG_CHECK_INTERVAL` (default `5000` ms), `ACCOUNT_STATE_KAFKA_LAG_ADMIN_TIMEOUT` (default `10s`) and `ACCOUNT_STATE_KAFKA_LAG_MEASUREMENT_MAX_AGE` (default `30s`). The threshold is an offset-distance guardrail, not an exact count of application events or a time-based freshness SLA; tune it using measured event rates. See [active projection lag monitoring](docs/snapshot-kafka-contract.md#active-projection-lag-monitoring).


The active live consumer is also checked for stalled progress. For each partition with positive offset lag, the monitor considers the consumer's runtime state as well as the durable PostgreSQL checkpoint. A partition temporarily revoked during a Kafka rebalance receives the configured `ACCOUNT_STATE_KAFKA_CONSUMER_REBALANCE_GRACE` period (default `60s`) to be reassigned. This is longer than Kafka's default 45-second session timeout, reducing false positives during ordinary group rebalances. A newly reassigned partition also receives a fresh `ACCOUNT_STATE_KAFKA_CONSUMER_STALL_TIMEOUT` grace period (default `30s`). While a record handler is actively running, it is not considered stalled until `ACCOUNT_STATE_KAFKA_CONSUMER_PROCESSING_TIMEOUT` (default `4m`) elapses from the start of that handler, leaving a margin before Kafka's default five-minute `max.poll.interval.ms`. If a partition is assigned, has pending offsets, is not processing a record, and its durable checkpoint has not advanced within the stall timeout, it is considered stalled. The active generation is then marked `DEGRADED` with reason `KAFKA_CONSUMER_STALLED:` and REST reads return HTTP 503. Partitions with zero lag are not considered stalled. When durable progress resumes and lag returns within its threshold, the monitor clears only its own stall/lag degradation, provided no unresolved DLT incidents remain. The `account_balance_kafka_consumer_stalled_partitions` metric reports the number of stalled partitions.


The shared Kafka consumer factory uses `max.poll.records=1` for the service's managed live and snapshot consumers, so a large batch cannot keep a listener thread busy across many records long enough to exceed the poll interval. `max.poll.interval.ms` is explicitly set to 10 minutes, while the live projection monitor marks a record handler as stalled after 4 minutes. This gives the handler a bounded recovery window before Kafka can remove the consumer from its group. If a handler exceeds the processing timeout, the active projection is degraded and REST reads return HTTP 503; the timeout does not forcibly interrupt application code or roll back an already committed PostgreSQL transaction. If a handler remains blocked beyond the Kafka poll interval, Kafka can reassign the partition to another service instance. Durable PostgreSQL checkpoints and event idempotency protect replay after reassignment. In a single-instance deployment, a permanently blocked listener thread still requires process/container recovery; Kafka reassignment alone cannot create another consumer instance.
