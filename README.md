# Account Balance Service

Read-only account and balance projection for the DBO platform.

## Architecture decisions

- ABS is the only source of truth for accounts and balances.
- Kafka carries complete account and balance state snapshots from ABS.
- gRPC is intended for initial snapshot loading, lookup of a missing account, and reconciliation.
- PostgreSQL stores a local, independently versioned account and balance projection; it is not the system of record.
- Redis is intentionally excluded from the first implementation.
- Customer ownership is derived from the authenticated JWT claim `customerId`. A caller-supplied header or request field is never trusted for ownership.

## Read API

- `GET /api/v1/accounts` — list the authenticated customer's accounts.
- `GET /api/v1/accounts/{accountId}` — currently reads the local projection; the ABS gRPC fallback for a PostgreSQL miss is planned.
- `GET /api/v1/accounts/{accountId}/balance` — currently reads the local balance projection; missing-account resolution through ABS gRPC is planned.

A gRPC fallback must verify the ABS owner against the JWT customer ID. Return 404 for both unknown and foreign accounts to avoid disclosing account existence.

## Kafka event contract

The consumer reads one topic, configurable through `ACCOUNT_STATE_UPDATES_TOPIC` (default: `account-state-updates`). Both event types must use `accountId` as the Kafka message key. This keeps all state changes for one account in the same partition and preserves their order.

Every event contains:
- `eventType`: `ACCOUNT_SNAPSHOT` or `BALANCE_SNAPSHOT`
- `eventId`: globally unique UUID for idempotency
- `sourceSystem`: must be `ABS`
- `accountId`: UUID
- `occurredAt`: ABS state timestamp in ISO-8601 format

Account snapshot payload additionally contains `customerId`, `accountNumberMasked`, `accountType`, `currency`, `status`, optional `openedAt`/`closedAt`, and `accountVersion`.

Balance snapshot payload additionally contains `currentBalance`, `availableBalance`, `blockedAmount`, and `balanceVersion`. Amounts are decimal values with at most four fractional digits. Negative current/available balances are permitted; `blockedAmount` must be non-negative.

Example account event:

```json
{
  "eventType": "ACCOUNT_SNAPSHOT",
  "eventId": "11111111-1111-4111-8111-111111111111",
  "sourceSystem": "ABS",
  "accountId": "22222222-2222-4222-8222-222222222222",
  "customerId": "33333333-3333-4333-8333-333333333333",
  "accountNumberMasked": "****1234",
  "accountType": "CURRENT",
  "currency": "RUB",
  "status": "ACTIVE",
  "openedAt": "2026-01-10T10:00:00Z",
  "closedAt": null,
  "accountVersion": 1,
  "occurredAt": "2026-01-10T10:00:00Z"
}
```

Example balance event:

```json
{
  "eventType": "BALANCE_SNAPSHOT",
  "eventId": "44444444-4444-4444-8444-444444444444",
  "sourceSystem": "ABS",
  "accountId": "22222222-2222-4222-8222-222222222222",
  "currentBalance": 12500.0000,
  "availableBalance": 10000.0000,
  "blockedAmount": 2500.0000,
  "balanceVersion": 7,
  "occurredAt": "2026-01-10T10:05:00Z"
}
```

The account snapshot should be published before the first balance snapshot for a new account. Account and balance versions are independent. The consumer:
- rejects events not originating from ABS or with an invalid contract;
- updates only the projection represented by the event type;
- ignores stale versions;
- records processed event IDs in the same PostgreSQL transaction as the projection update;
- serializes updates for an account using a PostgreSQL row lock.

Kafka failure handling:
- transient processing failures are retried three times after the initial attempt, with a one-second delay between attempts;
- retries are blocking on the source partition, preserving the partition's event order while a failed record is retried;
- invalid event contracts (`IllegalArgumentException`) and deserialization failures are not retried and are sent directly to the dead-letter topic;
- the dead-letter topic defaults to `account-state-updates.DLT` and can be overridden with `ACCOUNT_STATE_UPDATES_DLT_TOPIC`;
- the DLT producer preserves original bytes for deserialization failures and writes successfully deserialized JSON payloads as JSON;
- before publishing a recovered record to DLT, the error handler stores its source topic, partition, offset, exception and an `UNRESOLVED` marker for every currently active or in-progress projection generation. This deliberately conservative association also covers deserialization failures that happen before the listener can identify a generation;
- a DLT failure remains unresolved until an explicit controlled replay/resolution workflow records its outcome. No such automatic resolution is performed yet;
- the DLT topic must be provisioned with at least the same number of partitions as the source topic. DLT messages are retained for investigation and controlled replay; the service does not automatically consume them.

Events are full snapshots, not deltas. A balance event never changes account metadata, and an account event never changes the balance.

## Projection generations

Projection data is generation-scoped from the initial database schema:

- `projection_generation` stores the lifecycle and snapshot metadata for each projection generation.
- `projection_control` contains the single `ACCOUNT_STATE` row with active and building generation pointers.
- The initial schema seeds one active generation (`00000000-0000-0000-0000-000000000001`) and points `projection_control.active_generation_id` to it.
- `accounts` and `account_balances` use the composite primary key `(generation_id, account_id)`; the balance row has a matching composite foreign key to its account.
- `processed_events` includes `generation_id` in its primary key, so an event can be processed independently by different projection generations.
- `projection_generation_partition_progress` stores a per-generation, per-topic, per-partition exclusive progress position. Its initial value comes from the snapshot watermark; Kafka event handling advances it to the offset immediately after the successfully handled record.
- `projection_generation_dlt_failure` stores generation-scoped unresolved DLT records keyed by source topic, partition and offset. A record is associated with all active/in-progress generations because the shared topic is consumed by independent groups and deserialization may fail before listener invocation.
- `projection_generation_cutover_request` stores the DBO-generated idempotency key before the ABS RPC is called. A retry reuses the same `cutoverRequestId`; ABS must return the same barrier for repeated calls with that key.
- `projection_generation_barrier_registration` stores the expected `snapshotId` and `cutoverRequestId` for every snapshot partition before the ABS RPC. Its `barrier_id` is initially null and is filled after the ABS response is confirmed. This pre-registration handles the race where Kafka delivers a barrier before the gRPC response reaches DBO.
- `projection_generation_partition_barrier` stores the actual Kafka offset and event ID for the cutover barrier acknowledged in each partition of a generation. The building consumer validates `eventType`, `sourceSystem`, `snapshotId`, `cutoverRequestId`, `barrierId`, payload partition and the actual Kafka topic/partition. It can persist an early barrier while the gRPC response is still pending; readiness remains blocked until DBO confirms the same `barrierId` from ABS. The acknowledgment and progress advance to `barrier offset + 1` are committed in one PostgreSQL transaction.
- Projection changes, the processed-event marker, and partition progress are committed in the same PostgreSQL transaction. Kafka acknowledges the record only after the listener method returns successfully.
- Partition progress is a high-water mark, not by itself proof that every earlier record was applied: a record recovered to DLT can be followed by later successful records. Activation readiness therefore requires both barrier progress and zero unresolved generation-relevant DLT failures.
- `ProjectionGenerationService.markReadyToActivate()` changes `CATCHING_UP` to `READY_TO_ACTIVATE` only after `ProjectionReadinessService` confirms that every snapshot partition has an initialized offset, the same cutover barrier has been acknowledged in every partition, persisted progress is beyond each actual barrier offset, and no unresolved DLT failures remain.
- The protobuf contract includes `CreateCutoverBarrier`. `ProjectionCutoverBarrierRequestService.requestAndRegister()` persists the request before calling ABS, applies a 15-second RPC deadline, validates the response partition set, and registers the confirmed barrier. If the RPC fails or its response is lost, the request remains `REQUESTED`; retrying uses the same idempotency key. An internal admin endpoint `POST /internal/api/v1/projection-generations/{generationId}/cutover-barrier` invokes `ProjectionCutoverBarrierRequestService.requestAndRegister()`. It is protected by the JWT authority `SCOPE_projection.admin`; ordinary authenticated customer tokens cannot call it. The endpoint accepts no client-supplied snapshot or request identifiers: both are loaded/generated and persisted by DBO, and repeated calls reuse the same idempotency key. A successful response returns the persisted request and barrier registration state. `GET /internal/api/v1/projection-generations/{generationId}/cutover-barrier` reads the persisted status without calling ABS. If ABS returns gRPC `UNAVAILABLE`, `DEADLINE_EXCEEDED`, or `RESOURCE_EXHAUSTED`, the POST responds with HTTP 503 and the persisted `REQUESTED` state plus `lastError`; retrying the same POST reuses the original `cutoverRequestId`. This is safe even if ABS created the barrier but its response was lost, because ABS must implement idempotency for that key. Other upstream contract or application errors are not disguised as transient availability failures.
- REST reads resolve the active generation through `projection_control`. Kafka consumption uses `ProjectionGenerationKafkaContainerManager`: it creates a separate listener container per generation, and each container captures its immutable `generationId` when created. The event handler never looks up `building_generation_id` while processing a record. Each generation uses its own consumer group; the seeded initial generation retains the original `account-balance-service` group so its already initialized offsets are not lost. New generations use `<group-prefix>-<generationId>`. Snapshot page writes also receive an explicit generation ID.

The generation registry permits at most one active generation and at most one in-progress generation. Lifecycle statuses are `BUILDING`, `SNAPSHOT_LOADING`, `SNAPSHOT_EXPIRED`, `CATCHING_UP`, `READY_TO_ACTIVATE`, `ACTIVE`, `RETIRED`, and `FAILED`.

The first snapshot is loaded into the seeded initial generation. REST reads are available only after that generation's synchronization state reaches `COMPLETED`; while the initial snapshot is incomplete or expired, account endpoints return HTTP 503 rather than exposing partial data. A normal rebuild uses a separate building generation and a generation-specific Kafka consumer group, so active and building projections receive source events independently.

If the very first snapshot expires before the initial generation has ever been activated from a completed snapshot, DBO preserves its partial rows and marks only its synchronization state `SNAPSHOT_EXPIRED`; the seeded generation remains the active pointer but is not served and its Kafka consumer is not started. An operator can then create a new building generation. The new generation receives a new UUID, which is also the ABS `BeginAccountSnapshotRequest.request_id`, and therefore gets a distinct immutable snapshot and consumer group. DBO loads the replacement snapshot into that generation, initializes its offsets, catches up, and follows the regular barrier/readiness/activation protocol. During this recovery, the initial incomplete generation is not started and is not required to have runtime Kafka progress; activation retires it only after the replacement generation passes all readiness checks. This exception is limited to the seeded initial generation that has never completed its first snapshot. Expiration of any later building generation follows the normal fail-and-recreate workflow.


## Synchronization

The initial snapshot flow is being implemented in stages. The protobuf contract is in `src/main/proto/account_balance_sync.proto`; the service can request a snapshot descriptor from ABS, persist its identity/token/expiry and partition watermarks, and load pages using the saved opaque cursor. Each page's projection updates and cursor advancement are committed in one PostgreSQL transaction. Kafka offsets are initialized from the ABS watermarks after all pages are loaded.

### Required ABS consistency guarantee

ABS must expose a snapshot and Kafka boundary that describe the same logical point in its state history. The DBO service must not infer this boundary by independently reading the ABS database and the current Kafka end offsets.

The required semantics of `BeginAccountSnapshot` are:

1. ABS establishes a consistent database view of account and balance state and assigns it an immutable `snapshot_id` and expiring `snapshot_token`.
2. ABS determines a logical cut in its committed source changes. The snapshot contains the state resulting from all changes up to that cut.
3. Before returning, ABS guarantees that every Kafka event representing a change included in that snapshot has been published to `account-state-updates`.
4. ABS returns one `next_offset_exclusive` value for every partition of that topic. For each partition, all relevant events before that offset are already reflected in the snapshot. Events at or after that offset represent changes that the consumer must process after loading the snapshot.
5. The snapshot pages remain immutable and are read using the same token. An expired token must fail explicitly. DBO must not continue with a different snapshot against the partially populated live projection; a replacement snapshot must be loaded into a separate staging generation and activated atomically.

A suitable ABS-side implementation is to coordinate the database snapshot with its transactional outbox (or equivalent durable change log), then publish a barrier for every Kafka partition after all outbox events belonging to the snapshot cut have been published. The returned partition watermark is the offset immediately after that partition's barrier. The publisher must also prevent events for changes after the snapshot cut from being written ahead of that barrier; otherwise those events would fall below the watermark and be skipped by DBO. In other words, the barrier separates the two sides of the cut in each partition: snapshot-covered events first, barrier next, post-cut events after it. The exact mechanism belongs to ABS, but the externally observable guarantee above is mandatory. Merely querying Kafka end offsets after reading the database is not sufficient.

### DBO bootstrap sequence

The bootstrap runs automatically during application startup. `AccountSyncBootstrapCoordinator` restores generation-bound containers only after each generation's snapshot is complete and its own consumer-group offsets have been initialized. The active generation container is started first. If a building generation exists, its snapshot and offsets are resumed independently, then its status is advanced to `CATCHING_UP` (or its existing `CATCHING_UP` / `READY_TO_ACTIVATE` state is restored) before its container starts. Every container is bound to one generation ID for its entire lifetime and uses one consumer thread to preserve sequential processing within partitions. If ABS or Kafka is temporarily unavailable, startup logs the failure and the affected container remains stopped; bootstrap can be resumed on restart.

The sequence is:

1. On a fresh projection, create a synchronization record with status `SNAPSHOT_LOADING`.
2. Call `BeginAccountSnapshot`. Persist the `snapshot_id`, `snapshot_token`, topic, and every partition's `next_offset_exclusive` before downloading pages.
3. Fetch pages using the same snapshot token. Apply each page and persist its next page token/progress marker in the same PostgreSQL transaction. Repeating a page after a crash must be safe; projection writes use the existing independent account/balance version checks.
4. When all pages are applied, change status to `OFFSETS_INITIALIZING`.
5. While the consumer group is inactive, verify that the ABS watermark partition set exactly matches the Kafka topic partition set, then set the group offset for every partition to the ABS-provided `next_offset_exclusive` using Kafka Admin API.
6. After Kafka confirms the offset update, persist all partition flags as initialized and mark the bootstrap `COMPLETED` in one PostgreSQL transaction. The application startup coordinator then starts the listener. It consumes only events at or after the snapshot boundary.

On subsequent application restarts, if bootstrap is `COMPLETED`, do not reset offsets. Start the listener and let Kafka resume from the group's committed offsets. If the process crashes during bootstrap, resume the same snapshot while its token is valid. If the initial snapshot expires, mark its synchronization state `SNAPSHOT_EXPIRED`, preserve partial projection data and metadata, and keep the listener stopped. The seeded initial generation remains marked `ACTIVE` as the control pointer, but REST reads are blocked until a completed generation is activated. Create a fresh building generation and load the replacement snapshot there; never request a replacement snapshot over partially populated rows. For an expired building-generation snapshot, mark both its sync state and generation `SNAPSHOT_EXPIRED`, then use the regular fail-and-recreate workflow. Never start a listener against a partially installed snapshot.

The synchronization schema is generation-scoped: `account_sync_state` uses `(sync_name, generation_id)` as its primary key, and `account_sync_partition_state` uses `(sync_name, generation_id, topic, partition_id)`. Each generation therefore retains its own snapshot identity, token, cursor, and partition watermarks. Expired tokens are persisted as `SNAPSHOT_EXPIRED`; a replacement is loaded into a new building generation rather than overwriting a partially loaded generation.

This first bootstrap is intended for an empty projection. Replacing a populated projection is a different operation: a paginated snapshot cannot simply upsert records because accounts removed from ABS would remain locally. A future rebuild/re-sync must load into staging tables or a new projection generation and atomically switch the active generation; do not delete live projection rows at the beginning of a long-running snapshot.

A crash between setting Kafka offsets and marking bootstrap complete is recoverable: the listener is still stopped, and the coordinator can safely set the same offsets again. The consumer group must remain inactive throughout this phase. Do not mark the bootstrap complete until all partition offsets have been initialized successfully.


For an individual missing account, `GetAccount` provides a point lookup and is not a replacement for the full snapshot protocol. The caller must still verify that the returned `customer_id` matches the authenticated JWT customer ID before returning account data.

Reconciliation compares ABS versions with local versions and never blindly overwrites a newer projection.

### Persisted bootstrap state

The synchronization schema is extended for resumable snapshot bootstrap:

- `account_sync_state` stores the lifecycle status, snapshot ID/token, page cursor, and lifecycle timestamps. The cursor and snapshot token are text-sized because ABS returns opaque tokens whose length is not controlled by DBO.
- `account_sync_partition_state` stores one row per synchronization name, Kafka topic, and partition. It persists the ABS `next_offset_exclusive` watermark and whether that partition's consumer-group offset was initialized.
- The partition table has a generation-scoped composite primary key and a foreign key to the parent synchronization state; deleting a parent state cascades to its partition rows.

The existing single-partition fields in `account_sync_state` are retained for compatibility but are not used as the authoritative per-partition Kafka progress. `account_sync_partition_state` is the authoritative location for initial snapshot watermarks, while `projection_generation_partition_progress` tracks runtime progress after Kafka consumption starts. The initial schema defines the generation-aware projection tables before the service is deployed; there is no populated legacy projection to migrate.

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
- Generation-scoped account, balance, processed-event, synchronization-state, and Kafka partition-progress persistence; active-generation routing for REST reads and independent building-generation event processing.
- Kafka processed-event and synchronization-state schema.
- JPA projection entities and repositories.
- Read-only customer-scoped REST endpoints backed by PostgreSQL.
- Kafka consumer for ABS account and balance snapshots with version checks and transactional idempotency.
- Kafka container startup is gated by `AccountSyncBootstrapCoordinator`: a generation's container starts only when its `ACCOUNT_STATE` synchronization record has status `COMPLETED`. On restart, the generation-specific consumer-group offsets are reused and are not reset by the coordinator.
- gRPC client dependencies, protobuf/gRPC stub generation, and a configurable ABS channel (`ABS_GRPC_HOST`, `ABS_GRPC_PORT`) are configured. The channel currently uses plaintext transport for local development.
- `AccountSnapshotBootstrapService` can call `BeginAccountSnapshot`, validate the descriptor and partition watermarks, and persist the snapshot token, expiry, topic, and watermarks in one database transaction. An existing synchronization record is reused on restart.
- `AccountSnapshotPageService` loads immutable ABS snapshot pages using the persisted cursor. Account and balance projection updates plus cursor advancement are atomic per page. Deterministic event IDs make replay of a page safe after a crash. The final page moves the sync state to `OFFSETS_INITIALIZING`.
- `AccountKafkaOffsetInitializationService` verifies that the Kafka consumer group has no active members and that ABS watermarks cover exactly the current topic partitions. It then sets every group offset to the corresponding `next_offset_exclusive` and persists completion only after Kafka confirms the update.
- `AccountSyncBootstrapCoordinator` orchestrates active and building generation bootstrap. Each projection generation has its own consumer group and starts consuming only after snapshot pages and watermark-based offsets are installed.
- `ProjectionCatchUpMonitor` periodically compares the building group's committed offsets with Kafka's observed end offsets and reports per-partition lag. Reaching zero observed lag is informational only; the actual readiness gate additionally requires persisted per-partition barrier acknowledgments and no unresolved DLT failures.
- `ProjectionReadinessService` and `ProjectionGenerationService.markReadyToActivate()` enforce the fail-closed transition from `CATCHING_UP` to `READY_TO_ACTIVATE`. `ProjectionCutoverBarrierService` pre-registers the expected request identity, records actual per-partition acknowledgments, and confirms the ABS response. Readiness requires the request to be `REGISTERED`, all partition barriers to match, progress to pass every barrier, and no unresolved DLT failures.

`AccountSnapshotPageService.loadAllPages()` resumes from the persisted cursor and applies each page atomically. The complete initial bootstrap is invoked automatically during startup. If ABS/Kafka is unavailable, the bootstrap logs the failure and leaves the listener stopped. If ABS reports an expired/invalid snapshot token (gRPC `FAILED_PRECONDITION`) or the locally stored expiry has passed, the sync state is marked `SNAPSHOT_EXPIRED`; the partial projection and snapshot metadata are preserved, and a replacement snapshot is not started until a staging projection rebuild exists. gRPC fallback for missing accounts and reconciliation remain future work.

### Projection generation lifecycle

The rebuild lifecycle is controlled through the internal API (scope `projection.admin`):

1. `POST /internal/api/v1/projection-generations` creates one new generation in `BUILDING` and stores its ID in `projection_control.building_generation_id`.
2. `POST /internal/api/v1/projection-generations/{generationId}/start` begins or resumes the ABS snapshot bootstrap. It is safe to retry. Once snapshot pages and initial Kafka offsets are complete, the generation enters `CATCHING_UP` and its generation-bound Kafka consumer starts.
3. `GET /internal/api/v1/projection-generations/{generationId}` returns the persisted generation status and snapshot metadata.
4. Continue with the cutover barrier, readiness and activation steps described below.
5. `POST /internal/api/v1/projection-generations/{generationId}/fail` safely aborts the current building generation. The building consumer is stopped before the database pointer is cleared. An optional body can supply a reason: `{"reason":"snapshot expired; restarting rebuild"}`.

Only one building generation is allowed. A failed generation remains isolated and its projection rows are not used by the active API. A replacement rebuild always receives a new generation ID and a new consumer group, so partially loaded rows and old Kafka offsets are not reused.

If a building-generation snapshot expires, both `account_sync_state` and `projection_generation` are atomically marked `SNAPSHOT_EXPIRED`. The operator must fail that building generation and create a new one; the already-completed active generation continues serving requests. A retry of `/start` for the expired generation reports `SNAPSHOT_EXPIRED` and does not request another snapshot under the same generation ID. The one exception is expiration of the first snapshot in the seeded initial generation: because no completed projection exists to serve, DBO blocks account REST reads, retains the partial generation, and permits a fresh building generation to replace it through the same snapshot/barrier activation process.

The DBO uses the generation UUID as `BeginAccountSnapshotRequest.request_id`. ABS must treat this as an idempotency key and return the same immutable snapshot descriptor for retries, including when the original RPC timed out after ABS created the snapshot. A replacement generation uses a new request ID. Snapshot descriptor and page cursor are mirrored on `projection_generation`; the cursor and applied page contents are committed in the same transaction. The generation's `completed_at` is set only after the snapshot pages are applied and the initial Kafka consumer offsets are initialized.

### Projection generation activation

The controlled activation sequence is:

1. Request and register the ABS cutover barrier using `POST /internal/api/v1/projection-generations/{generationId}/cutover-barrier`.
2. Wait until the building consumer has processed the barrier in every expected partition and all unresolved DLT failures for that generation have been resolved.
3. Validate readiness using `POST /internal/api/v1/projection-generations/{generationId}/ready`. This changes `CATCHING_UP` to `READY_TO_ACTIVATE` only if the readiness checks pass.
4. Activate using `POST /internal/api/v1/projection-generations/{generationId}/activate`.

Activation stops both generation-bound Kafka containers before comparing their persisted per-partition progress. Listener shutdown drains in-flight record processing; Kafka continues retaining records while the containers are stopped. The building generation must not be behind the active generation in any partition. The final readiness check, progress comparison, generation status changes, and `projection_control` pointer swap run in one PostgreSQL transaction.

After the database switch commits, the old generation becomes `RETIRED`, the new generation becomes `ACTIVE`, and the new active container is restarted with the same generation-specific consumer group and retained offsets. If the database transaction fails, the previous active and building containers are restored in their original roles. If the process fails after the database commit but before the new container starts, application startup restores the generation referenced by `projection_control`; the retired generation is not resumed.

The active consumer also advances its persisted progress when it observes a `CUTOVER_BARRIER`. It does not register the barrier as a building-generation acknowledgment, but this keeps the final A/B position comparison based on the same Kafka stream positions. This orchestration currently assumes a single running `account-balance-service` instance owns both generation containers. Before deploying multiple service replicas, container ownership and activation must be coordinated with a distributed lease or a single active consumer owner; a local in-memory container manager cannot pause consumers running in other replicas.

#### Crash recovery during activation

No separate "activation in progress" flag is required for the database cutover: the status changes and the `projection_control` pointer update are committed in the same PostgreSQL transaction. On restart, that committed control row determines which generation is authoritative.

| Failure point | Durable database state | Startup recovery |
|---|---|---|
| Before either container is stopped | A is `ACTIVE`, B is `READY_TO_ACTIVATE` | Start A and restore B as a building consumer |
| After A stopped, before B stopped | A is still `ACTIVE`, B is still `READY_TO_ACTIVATE` | Start both containers again in their original roles |
| After both stopped, before the activation transaction commits | A is still `ACTIVE`, B is still `READY_TO_ACTIVATE` | Start A and restore B as a building consumer |
| During the PostgreSQL transaction, before commit | Transaction rolls back; A remains active | Start A and restore B as a building consumer |
| After PostgreSQL commit, before B's container starts | B is `ACTIVE`, A is `RETIRED`, the building pointer is empty | Start B only; never restart A |
| After B starts | B is `ACTIVE`, A is `RETIRED` | Recreate B's container using its existing consumer-group offsets |

The application startup coordinator reads `projection_control` and the generation-scoped synchronization state. A completed snapshot is reused; it is not requested again. An unfinished building snapshot resumes from its persisted cursor. An expired snapshot remains stopped and requires a new staged generation rather than overwriting the active projection.

For a Kafka record, the projection update, `processed_events` entry, and next-offset progress are committed in one PostgreSQL transaction. The listener acknowledges the record only after the handler returns. If the process crashes after the database commit but before Kafka commits the consumer offset, Kafka can redeliver the record: the generation-scoped `processed_events` key makes the projection update idempotent, while progress is advanced again to the record's next offset. This is at-least-once delivery with transactional database idempotency, not a distributed transaction between Kafka and PostgreSQL.

Container shutdown now waits for Spring Kafka's stop callback, with a configurable timeout (`app.kafka.consumer.stop-timeout`, default `30s`). A timeout aborts activation before the database pointer is switched. Activation requests are serialized within one application instance. The activation endpoint is idempotent for a retry after a successful database commit: if the requested generation is already the active generation and there is no building pointer, it returns the committed activation result and ensures the active container is running.

This recovery protocol still assumes a single service instance owns the generation containers. It does not coordinate containers across multiple replicas.
