# Kafka snapshot stream contract (v1)

This document describes the contract expected by DBO. The ABS publisher is external to this repository; no ABS-side implementation is included here.

## Topics and keys

| Topic | Direction | Kafka key |
|---|---|---|
| `account-state-updates` | ABS → DBO live state | `accountId` |
| `account-state-snapshot-requests` | DBO → ABS request | `requestId` |
| `account-state-snapshot-data` | ABS → DBO snapshot records | `accountId` |
| `account-state-snapshot-control` | ABS → DBO lifecycle/manifest | `requestId` |

The topic names are configurable in DBO. All topics must exist before the application starts. The snapshot data topic must use `cleanup.policy=delete` (not compaction) and both snapshot topics must retain records long enough for every DBO generation to finish or resume its import. Otherwise a later export could compact or expire records that an earlier generation has not consumed yet.

## Kafka partition-count lifecycle

The partition count and partition IDs of `account-state-updates` are treated as immutable during the lifetime of a projection generation. DBO persists one durable next-offset checkpoint per generation and live-topic partition. The consumer requires a checkpoint for every partition assigned by Kafka; it must not guess an offset for a newly added partition or silently ignore a removed partition.

DBO periodically compares the actual Kafka live-topic partition set with the partition set persisted for the active generation. A mismatch degrades the active projection and REST reads fail closed with HTTP 503. A temporary Kafka metadata lookup failure is logged and retried; it is not by itself treated as proof that the partition set changed. A building generation also cannot pass catch-up/readiness when its persisted partition set differs from Kafka metadata.

Changing the live topic partition count therefore requires a controlled projection rebuild:
1. Coordinate the change with the ABS publisher and DBO operations; do not expand partitions while expecting the current active generation to remain healthy.
2. Ensure the DLT topic has at least as many partitions as the live source topic, because DBO publishes failed records to the same partition number.
3. Apply the partition change.
4. Start a new full snapshot/rebuild after the new partition set is in place. The new generation captures offsets and creates checkpoints for the new partition set.
5. Allow the new generation to validate its snapshot, consume live events from all partitions, resolve any DLT failures, and pass the final readiness check before activation.

Do not attempt to repair a partition-count mismatch by manually inserting or deleting checkpoint rows or by resetting consumer-group offsets. The snapshot barrier and per-generation checkpoints must be recreated together. If the partition set changes again during a rebuild, that generation must not be activated; restart the rebuild after the partition topology is stable.

Because Kafka's key-to-partition mapping can change when the partition count increases, records for one `accountId` may be routed to a different partition after expansion. The full snapshot plus the captured live offsets is what re-establishes a consistent projection; per-account version checks remain mandatory across the transition.

## Kafka retention and recovery window

The live `account-state-updates` topic must retain every event for longer than the maximum planned DBO outage plus the time required to restart consumers and catch up. The retention window is an operational recovery objective, not merely a storage preference. It must also account for incidents in which operators cannot immediately restore the service. ABS must not rely on DBO being continuously available.

The DBO stores a durable next-offset checkpoint per generation and periodically compares it with Kafka's earliest available offset. If the active generation's next offset is older than Kafka's earliest available offset, DBO marks the active projection `DEGRADED`; REST reads fail closed with HTTP 503. DBO must not skip to the earliest retained offset because that would silently omit account changes. Recovery requires a new full snapshot/rebuild. If a building generation loses required live history before catch-up, DBO fails that generation and it must be rebuilt from a fresh snapshot.

The same retention check applies at rebuild readiness: every persisted live next offset must be within the currently retained range and no greater than the current end offset. A generation whose required history has expired cannot be activated.

Snapshot data and control records have a separate lifecycle. The snapshot request has an ABS-provided expiry; if it expires before all snapshot partitions validate, DBO expires/fails that request and does not activate the incomplete generation. The snapshot-data topic must retain records at least until the longest supported snapshot export, DBO restart, resume and validation window has elapsed. The current development compose configuration sets snapshot-data retention to seven days; this is a development default, not a production recovery guarantee. Increase it when the operational recovery window requires more time.

The DLT topic has a separate retention policy. DBO persists the original failed record payload and metadata in PostgreSQL before an incident is considered durably recorded, so DLT topic retention is not the only copy used by the repair workflow. Nevertheless, DLT retention must cover the operational investigation and monitoring window.

PostgreSQL is the durable incident store:
- An `UNRESOLVED` incident and its original key, payload, headers and exception details must be retained until an operator successfully replays or repairs the record. There is no time-based expiry for unresolved incidents.
- A `RESOLVED` incident remains as an audit/idempotency record, including its original payload and resolution details. This implementation does not automatically purge resolved incidents or repair audit records. Any future retention/pseudonymization policy must be approved against the bank's audit, legal and data-retention requirements before implementation; do not guess a universal retention period.
- The DLT failure table has a restrictive foreign key to the projection generation, and the repair audit table has a restrictive foreign key to its failure record. Deleting a generation or failure row is therefore rejected while dependent DLT evidence exists; there is no cascade deletion of incident payloads during generation cleanup.
- Database backups and point-in-time recovery must include both DLT failure and repair tables. Backup retention must be at least as protective as the approved incident/audit retention policy. A backup restore must preserve unresolved incident rows before consumers are allowed to resume.
- The current development Compose setup uses a persistent PostgreSQL volume but does not define an automated backup job or backup schedule. A persistent volume is not a backup; production deployment must add and monitor PostgreSQL backups/PITR before relying on this incident-retention policy.

Do not delete unresolved incident rows or their payloads as a substitute for DLT retention management. Do not use manual SQL deletion or cascade-based generation cleanup to clear DLT incidents.

For production, configure and monitor retention explicitly for the live, snapshot-data, snapshot-control and DLT topics. Do not rely on an undocumented broker default. Alert well before the oldest unprocessed offset approaches the topic's earliest retained offset, and maintain sufficient broker disk capacity for the selected retention window.

## Request

DBO captures the latest offsets of the live, snapshot-data and snapshot-control topics, persists them, starts its three consumers from those offsets, and only then publishes the request.

Example:

```json
{
  "messageType": "SNAPSHOT_REQUEST",
  "schemaVersion": 1,
  "requestId": "uuid",
  "scope": "ALL_ACCOUNTS",
  "reason": "INITIAL_SYNC",
  "liveStartOffsets": {"0": 100, "1": 200},
  "snapshotDataStartOffsets": {"0": 300, "1": 400},
  "snapshotControlStartOffsets": {"0": 500},
  "requestedAt": "2026-12-16T10:00:00Z"
}
```

ABS must treat `requestId` as an idempotency key. Republishing the same request must return the same logical snapshot and `snapshotId`, not start a second export.

## Snapshot data

The data topic contains one complete account-state record for every account in the requested scope. For `scope=ALL_ACCOUNTS`, this includes open accounts, closed accounts and deleted accounts represented by explicit tombstones. Account and balance state are sent together so the DBO can apply the two independent versions atomically.

A deleted-account record must have `account.deleted=true`, a non-null `account.deletedAt`, `balance=null`, and `restrictions=[]`; a tombstone must never carry an active balance or active restrictions. A closed but non-deleted account is different: it remains in the projection, retains its balance, and remains queryable through the DBO account and balance APIs. For `status=CLOSED`, `closedAt` must be non-null; the record remains `deleted=false` and includes its balance snapshot. Closing an account does not itself imply deletion or a zero balance. A blocked but non-deleted account is also retained in the projection and remains queryable. Blocking does not imply account deletion, closure, or removal of the balance record. ABS remains authoritative for `currentBalance`, `availableBalance`, and `blockedAmount`; DBO stores and returns these values without deriving one from another or assuming that `status=BLOCKED` means `availableBalance=0`. ABS must publish a new balance snapshot with a higher `balanceVersion` whenever a block or unblock operation changes any balance field. The `blockedAmount` field must be non-negative; the available balance reflects the applicable ABS blocking and product rules. ABS must include deleted account IDs in every `ALL_ACCOUNTS` full snapshot for as long as an older event for that ID could still be delivered or replayed. ABS may retire a tombstone only when it can guarantee that no event with an older account version can ever be published or replayed. Account IDs are never reused for a different account. Account versions remain monotonic across deletion; the tombstone's `accountVersion` must be greater than every earlier account version for that ID. Absence from a full snapshot is never a deletion signal.

The record has `messageType=ACCOUNT_STATE_SNAPSHOT`, `schemaVersion=2`, `requestId`, `snapshotId`, a stable `eventId`, `sourceSystem=ABS`, `accountId`, `accountVersion`, `balanceVersion`, `restrictionsVersion`, `account`, `balance`, `restrictions`, and `occurredAt`. The `restrictions` field is mandatory and contains the complete set of currently active restrictions for that account; an empty array means there are no active restrictions. `restrictionsVersion` is a non-negative, monotonically increasing version for the complete restrictions set, independent of `accountVersion` and `balanceVersion`. Each restriction contains `restrictionId`, `restrictionType`, `reasonCode`, optional client-facing `description`, and `startedAt`. For a deleted account, `restrictions` must be empty. Monetary values are plain decimal strings (not JSON numbers or exponent notation), with at most four fractional digits and at most fifteen integer digits, matching PostgreSQL `NUMERIC(19,4)`. The Kafka key must equal `accountId`.

The ABS snapshot and live stream must use the same per-account version domains. Each `eventId` must be globally unique per logical event across the live and snapshot streams; retries of one logical event must retain the same `eventId`. A snapshot record must represent a consistent account-and-balance state. Every change not represented by that record must eventually be emitted to the live stream with a higher corresponding version. Deletion is terminal for an `accountId`: after emitting a deleted account state, ABS must never emit a later non-deleted state for that ID. A genuinely new account receives a new `accountId`. A deleted account must be represented explicitly; absence from the snapshot is not a deletion signal.

## Live account-state updates

Live events on `account-state-updates` use `accountId` as the Kafka key. ABS must publish changes for one account using the same key and monotonically increasing version in the corresponding version domain. Account metadata (including account status) is versioned by `accountVersion`; monetary state (`currentBalance`, `availableBalance`, and `blockedAmount`) is versioned independently by `balanceVersion`.

A block or unblock operation that changes any monetary field must produce a `BALANCE_SNAPSHOT` with a `balanceVersion` greater than the previous balance state. If the operation also changes account metadata such as `status`, ABS must additionally publish an `ACCOUNT_SNAPSHOT` with a greater `accountVersion`. The two version counters are independent; one must not be used as a substitute for the other.

Restrictions are published as full-set events using `eventType=ACCOUNT_RESTRICTIONS_SNAPSHOT`:

```json
{
  "eventType": "ACCOUNT_RESTRICTIONS_SNAPSHOT",
  "eventId": "uuid",
  "sourceSystem": "ABS",
  "accountId": "uuid",
  "restrictionsVersion": 12,
  "restrictions": [
    {
      "restrictionId": "uuid",
      "restrictionType": "DEBIT_RESTRICTION",
      "reasonCode": "REASON_CODE",
      "description": "Client-facing explanation",
      "startedAt": "2026-12-16T10:00:00Z"
    }
  ],
  "occurredAt": "2026-12-16T10:00:00Z"
}
```

The `restrictions` array is the complete set of currently active restrictions, not a delta. Adding or changing one restriction requires publishing the entire resulting set with a higher `restrictionsVersion`. Removing one restriction requires publishing the remaining set; removing all restrictions requires `restrictions=[]`. A missing or null array is invalid and must not be interpreted as an empty set. Each restriction has a stable `restrictionId`; `description` is optional. The restrictions version is independent of account and balance versions. A lower version is stale and ignored; the same version with an identical set is an idempotent duplicate; the same version with a different set is a consistency conflict handled through retry/DLT. The event's Kafka key must equal `accountId`. ABS must not publish a non-empty restrictions set for a deleted account.


### First-event ordering and missing-account handling

ABS is responsible for publishing the initial account state before dependent state events for a newly appearing account. The required order is:

1. `ACCOUNT_SNAPSHOT`
2. Any initial `BALANCE_SNAPSHOT`
3. Any initial `ACCOUNT_RESTRICTIONS_SNAPSHOT`

All records for the same account must use the exact `accountId` as their Kafka key. Kafka then preserves the order in which ABS appends those records to the same partition. The independent version counters protect against stale or duplicate state; they do not replace this initial dependency ordering.

DBO is a consumer and detector of source-contract violations; it does not control ABS publication. In particular, DBO does not reorder or defer balance/restrictions events, create a pending-event buffer, or call the ABS gRPC point-lookup API to resolve a missing account while consuming a Kafka record. If a `BALANCE_SNAPSHOT` or `ACCOUNT_RESTRICTIONS_SNAPSHOT` is processed while the account is absent from the projection, processing fails and follows the configured retry/DLT policy. After retries are exhausted, the original record is quarantined in DLT and its source-partition checkpoint remains blocked at that offset until an operator resolves the incident through the documented replay/repair workflow.

A DLT incident in this situation indicates that the expected account-before-dependent-event publication order was not observed by DBO. The source-side cause must be addressed before replay/repair; replaying the dependent event while its account is still absent will fail again. DBO can detect, quarantine and expose the violation, but cannot guarantee the order in which ABS publishes events.


DBO applies a balance event only when its `balanceVersion` is greater than the version stored in the projection. A lower version is stale and must not overwrite newer data. An event with the same version and identical monetary values is treated as an idempotent duplicate; the same version with different monetary values is a consistency conflict and is sent through the configured retry/DLT error handling. The same rules apply to account metadata using `accountVersion`.

Consequently, if an unblock event with `balanceVersion=11` is applied before a delayed block event with `balanceVersion=10`, the delayed event cannot restore the old blocked balance. Kafka partition ordering by `accountId` is useful, but version checks remain mandatory because retries, replays, and recovery can cause old records to be encountered again.

## Control messages

All control records use `requestId` as the Kafka key and include `schemaVersion=1`, `requestId`, `sourceSystem=ABS`, and the requested scope.

- `SNAPSHOT_STARTED`: `snapshotId`, `startedAt`, `expiresAt`.
- `SNAPSHOT_COMPLETED`: `snapshotId`, `dataTopic`, `totalAccounts`, `partitionCount`, `checksumAlgorithm`, `partitions`, `completedAt`, `expiresAt`.
- `SNAPSHOT_FAILED`: `failureReason`.

The `partitions` array has one entry for every partition captured by DBO. Each entry contains `partition`, `endOffsetExclusive`, `recordCount`, and `checksum`.

`endOffsetExclusive` is the Kafka offset immediately after the final snapshot record for that partition. For an empty partition it equals the captured start offset. It is not a count of records. Kafka offsets can contain gaps, so `recordCount` is supplied independently and is the number of snapshot records for this request in that partition. `totalAccounts` must equal the sum of partition record counts.

ABS must publish all snapshot data records successfully before publishing `SNAPSHOT_COMPLETED`. Use an idempotent producer and `acks=all`; publish the manifest only after the send acknowledgements are received. The control and data topics have no cross-topic ordering guarantee: DBO may receive the completion manifest before it has consumed the final data records.

Only one snapshot export may write to the shared snapshot-data topic at a time. Requests may be queued, but records belonging to different snapshots must not be interleaved. This keeps each request's partition offset range unambiguous.

## Checksum algorithm: SHA-256-CHAIN-V1

The checksum covers the complete JSON value of each snapshot data record (not Kafka headers or the key), in increasing Kafka offset order within each partition.

1. Canonicalize each JSON value as compact UTF-8 JSON:
   - sort object property names in ascending lexicographic order;
   - preserve array element order;
   - encode strings using JSON escaping;
   - encode integer values as base-10 integers without leading zeros;
   - encode decimal values in plain notation with trailing zeros removed;
   - encode booleans and null as JSON literals.
2. Initialize the chain state to 32 zero bytes.
3. For each record, calculate `H(i) = SHA-256(H(i-1) || canonicalJson(record))`, where `||` is byte concatenation.
4. Publish the final chain state as 64 lowercase hexadecimal characters.

For a partition with no snapshot records, the checksum is 64 zero characters. The DBO consumer implements this exact algorithm. Any change to canonicalization or the chain formula requires a new checksum algorithm identifier and schema/contract version.

## DBO live-consumer retry and DLT policy

The live `account-state-updates` consumer uses record-level acknowledgement and disables automatic offset commits. A record is considered successfully processed only after its projection update and durable partition progress have committed in PostgreSQL.

- Validation failures and unsupported event types represented by `IllegalArgumentException` are non-retryable and are sent directly to `account-state-updates.DLT`.
- Other processing failures receive the initial attempt plus three retries, with a one-second fixed delay between retries.
- Classified PostgreSQL connection failures use unlimited retries with exponential backoff: a five-second initial interval, doubling up to 60 seconds, with up to 20% random jitter (the final interval is capped at 60 seconds). Classification uses JDBC SQLState class `08` and PostgreSQL availability SQLStates `57P01` (admin shutdown), `57P02` (crash shutdown), and `57P03` (cannot connect now); when SQLState is absent, `SQLTransientConnectionException` and `SQLRecoverableException` are also treated as recoverable connectivity failures. Other data-access exceptions are not automatically classified as connectivity failures. `ContainerPausingBackOffHandler` pauses the affected listener container between attempts; its consumer continues polling while paused so it retains group membership without busy-waiting. The source record remains unacknowledged and is not sent to DLT solely because PostgreSQL is unavailable.
- Other processing failures, including bounded PostgreSQL lock-timeout/contention failures, receive the initial attempt plus three retries, with a one-second fixed delay between retries. Exhausted retries follow the normal DLT flow.
- PostgreSQL lock waits inside projection, DLT incident, replay and generation-activation transactions are bounded by `DATABASE_LOCK_TIMEOUT` (default `2s`), applied transaction-locally. A lock timeout is a transient processing failure, not a validation error: Kafka uses the normal retry policy and does not acknowledge the source record until processing succeeds or the configured retries are exhausted. If the lock remains unavailable through all retries, the record follows the existing DLT path; DLT is therefore the final recovery path, not the immediate response to ordinary short-lived contention.
- After retries are exhausted, DBO publishes the original record to the DLT, preserving its key, payload and headers, and adds the `dbo-generation-id` header. The DLT record is written to the same partition number as the source record; the DLT topic must therefore have at least as many partitions as the source topic.
- DBO records the unresolved DLT incident only after Kafka confirms the DLT publication. If DLT publication fails, recovery is not considered complete and the source record is not acknowledged as recovered.
- An unresolved DLT record blocks the durable checkpoint for its source partition at the earliest unresolved offset. Later successful records must not move the checkpoint past that offset.
- An unresolved DLT incident degrades an active projection. REST reads from a degraded projection return HTTP 503 rather than serving potentially stale data.
- After an operator repairs and replays the DLT record, DBO marks the incident resolved and advances the durable partition checkpoint only as far as the next unresolved DLT record permits.
- DLT delivery is at-least-once. Duplicate DLT publications are expected and are tracked idempotently by generation, source topic, partition and offset; a duplicate must not reopen an already resolved incident.

The live projection, snapshot-data and snapshot-control consumers all use container-pausing backoff handling. For the live projection consumer, only classified PostgreSQL connection failures receive unlimited jittered exponential retries (5-second initial interval, 60-second maximum); other retryable failures retain the bounded retry/DLT policy. Snapshot-data and snapshot-control consumers retain their existing unlimited one-second retry policy for all processing failures because skipping any record would invalidate the snapshot import or synchronization watermark. In each case the listener container pauses between attempts while its consumer continues polling; a database outage can pause the affected generation's live container and its snapshot containers, but does not block unrelated application threads or Kafka containers.

## Delivery and recovery requirements

- ABS keeps the same `eventId` when retrying the same logical snapshot record.
- ABS keeps the same `requestId` and `snapshotId` for retries of one request.
- DBO consumes at least once and persists projection changes, processed-event idempotency, partition progress, record count and rolling checksum in one PostgreSQL transaction.
- DBO does not treat `SNAPSHOT_COMPLETED` as proof that the data import is finished. It validates each partition only after its consumer progress reaches `endOffsetExclusive`, then compares count and checksum.
- The snapshot is eligible for catch-up only after every partition and the total account count validate successfully.


## Kafka topic identity and history-loss detection

When DBO captures the live-topic starting offsets for a projection generation, it also stores the Kafka topic UUID (`topicId`) alongside every live partition checkpoint in PostgreSQL. This identity belongs to the topic itself, not to its name or partition number.

The active projection consistency monitor periodically compares the stored topic UUID with the UUID returned by Kafka metadata. It also verifies that the persisted partition set matches the current topic, and that each durable next offset is within the current earliest and latest available offsets.

A missing or changed topic UUID, a changed partition set, an earliest offset greater than the durable next offset, or a durable next offset beyond the current end offset means the existing projection can no longer be proven consistent. DBO marks the active generation `DEGRADED`; REST reads return HTTP 503. Recovery requires a fresh full snapshot into a new projection generation. DBO must not silently reset the saved offsets or continue from the new topic's beginning.

The topic UUID check detects deletion and recreation under the same topic name even when the recreated topic has the same partition count and has already accumulated records. A transient Kafka metadata/list-offset failure is not treated as proof of data loss; the monitor logs it and retries the check.


## Partition topology changes during a rebuild

The active and building projection generations are checked independently. The active-generation consistency monitor compares the live topic partition set with the active generation's persisted checkpoints. The building-generation catch-up check performs the same partition-set comparison before calculating lag.

If the live topic gains or loses partitions while a generation is being built, or the topic disappears, the building generation is failed with a history-integrity reason. Its live consumer is stopped immediately; the snapshot consumer cleanup monitor stops its snapshot consumers after observing the terminal generation state. The generation cannot reach `READY_TO_ACTIVATE` and cannot replace the active generation. Cutover performs one more Kafka metadata, topic UUID, partition-set, and durable-offset check after both live consumers have stopped, closing the race between the periodic catch-up monitor and activation.

The active generation is not silently adapted to the new partition layout either. Its consistency monitor marks it `DEGRADED`; REST reads return HTTP 503 because the DBO projection can no longer prove that it has consumed every account event in order. This remains true even if the building generation is discarded. Once the Kafka topic topology is stable, recovery requires starting a new full snapshot generation and allowing it to catch up against the current partition layout.

A transient Kafka metadata or offset-query failure is not interpreted as a topology change. The monitor retries transient failures; only confirmed metadata mismatches or invalid durable offsets fail/degrade a generation.


## Kafka consumer startup and graceful shutdown

Kafka container assignment and shutdown use separate timeouts. The default partition-assignment timeout is 30 seconds; the default per-container stop timeout is 10 seconds. This avoids shortening startup tolerance just to make shutdown bounded.

The live projection, snapshot-control, and snapshot-data container managers stop their managed containers during application destruction. Because shutdown is sequential across managers and may include both active and building generations, the Compose service uses a 90-second `stop_grace_period`. Spring's graceful web shutdown phase remains 10 seconds; the longer container grace period gives the Kafka listener containers time to finish their current listener invocation and stop before Docker sends SIGKILL.

Environment overrides: `ACCOUNT_STATE_KAFKA_CONSUMER_ASSIGNMENT_TIMEOUT` and `ACCOUNT_STATE_KAFKA_CONSUMER_STOP_TIMEOUT`. Keep the Docker `stop_grace_period` comfortably above the worst-case cumulative stop time across all running listener containers.


## Active projection lag monitoring

DBO periodically compares the durable next offset stored for every active-generation live partition with the current Kafka end offset. Lag is calculated as `endOffset - nextOffsetToProcess`; the monitor does not use consumer-group committed offsets because the PostgreSQL checkpoint is the authoritative position for this projection.

The maximum allowed lag defaults to 1,000 Kafka offset units **per partition**. The check runs every five seconds and Kafka AdminClient requests use a ten-second timeout. If any active partition exceeds the configured threshold, DBO marks the active generation `DEGRADED`; REST account and balance reads return HTTP 503 rather than serving a projection known to be too far behind the ABS event stream.

When every partition returns to or below the threshold, the monitor clears only its own `KAFKA_LAG:` degradation. It does not clear a Kafka stream-integrity failure or an unresolved DLT incident. A pending DLT incident is checked before restoring `HEALTHY`. The integrity monitor may replace a lag reason with a stronger history/topology integrity reason, which requires a full projection rebuild.

Metrics are exposed at `/actuator/prometheus`:

- `account_balance_kafka_consumer_lag` — Kafka offset distance per partition, tagged by topic and partition.
- `account_balance_kafka_consumer_lag_records` — total Kafka offset distance across active live partitions.
- `account_balance_kafka_consumer_lag_threshold` — configured maximum lag per partition, exported with the live topic label.

Configuration:

- `ACCOUNT_STATE_KAFKA_MAX_LAG_RECORDS` — maximum permitted lag per partition; default `1000`.
- `ACCOUNT_STATE_KAFKA_LAG_CHECK_INTERVAL` — monitoring interval; default `5000` ms.
- `ACCOUNT_STATE_KAFKA_LAG_ADMIN_TIMEOUT` — Kafka metadata/offset request timeout; default `10s`.

The offset-distance threshold is an operational guardrail, not an exact event count or strict age-of-data SLA. The same record lag can represent very different staleness durations at different event rates; production thresholds should be tuned using observed traffic and business freshness requirements. A temporary Kafka metadata/offset-query failure does not automatically degrade or restore projection health; the monitor logs the failure and retries at the next interval.


### Lag measurement availability and freshness

The lag monitor exports two additional metrics:

- `account_balance_kafka_consumer_lag_measurement_available` — `1` when the latest complete measurement succeeded, otherwise `0`. It is set to `0` when the active generation/checkpoints are missing, Kafka metadata or offsets cannot be read, topic identity or partition topology cannot be verified, or durable offsets are invalid.
- `account_balance_kafka_consumer_lag_measurement_last_success_timestamp` — Unix timestamp in seconds of the last successful complete measurement. It remains unchanged when a measurement fails.

Grafana alerts when measurement availability is `0` or the last successful measurement is older than 30 seconds. The alert is independent of projection health: a monitoring failure alone does not set the active generation to `DEGRADED` or restore it to `HEALTHY`. The existing Kafka availability and topic-integrity monitors remain responsible for their respective health decisions. If the service itself is unreachable, the separate service-down alert applies.

The lag value is calculated from Kafka offsets, not from a count of application events. Kafka offsets can contain gaps (for example, due to compaction or transactional records), so `endOffset - nextOffsetToProcess` is an offset distance and an operational approximation of backlog, not a guaranteed exact count of user-visible records or a time-based freshness SLA.


### Consumer stalled-progress detection

In addition to the per-partition offset-lag threshold, the active projection monitor detects a consumer that has stopped making durable progress. For each partition with a positive lag (`endOffset > nextOffsetToProcess`), it considers the consumer's runtime assignment/processing state and the durable PostgreSQL checkpoint.

- If a partition is temporarily revoked during a Kafka rebalance, the monitor gives it the configured `ACCOUNT_STATE_KAFKA_CONSUMER_REBALANCE_GRACE` period (default `60s`) to be reassigned. This exceeds Kafka's default 45-second session timeout and avoids treating an ordinary group rebalance as a stalled consumer. A newly assigned partition receives a fresh grace period, so an old checkpoint timestamp from before the rebalance cannot trigger an immediate false positive.
- If a record handler is actively running, the partition is not considered stalled until `ACCOUNT_STATE_KAFKA_CONSUMER_PROCESSING_TIMEOUT` (default `4m`) elapses from the start of that handler. This separates legitimate long-running work from an idle consumer.
- If a partition is assigned, has pending offsets, is not currently processing a record, and its durable checkpoint has not advanced within the stall timeout, it is considered stalled.
- A partition with zero lag is never considered stalled merely because it has been idle.

When a partition remains unassigned beyond the rebalance grace period, its handler exceeds the processing timeout, or an assigned idle partition makes no durable progress within the stall timeout, the active generation is marked `DEGRADED` with reason prefix `KAFKA_CONSUMER_STALLED:`. REST reads return HTTP 503. The monitor continues to clear only its own `KAFKA_CONSUMER_STALLED:` or `KAFKA_LAG:` degradation after lag returns within threshold and no unresolved DLT incidents remain. It does not overwrite DLT or independent integrity degradation reasons.

The `account_balance_kafka_consumer_stalled_partitions` metric reports the number of stalled active partitions. Configure the idle-progress timeout with `ACCOUNT_STATE_KAFKA_CONSUMER_STALL_TIMEOUT` (default 30 seconds), the rebalance grace with `ACCOUNT_STATE_KAFKA_CONSUMER_REBALANCE_GRACE` (default 60 seconds), and the maximum handler duration with `ACCOUNT_STATE_KAFKA_CONSUMER_PROCESSING_TIMEOUT` (default 4 minutes). The four-minute handler limit leaves a safety margin before Kafka's default five-minute `max.poll.interval.ms`.


### Maximum poll interval and bounded record polling

The consumer factory explicitly sets `max.poll.records=1` and `max.poll.interval.ms=600000` (10 minutes), configurable through `ACCOUNT_STATE_KAFKA_MAX_POLL_RECORDS` and `ACCOUNT_STATE_KAFKA_MAX_POLL_INTERVAL_MS`. Fetching one record per poll prevents a large batch of individually valid records from accumulating enough sequential handler time to exceed the consumer poll interval. The 10-minute poll interval is longer than the 4-minute application processing timeout, leaving time for a slow handler to finish after the projection has already been marked `DEGRADED` and REST reads have been blocked.

If the handler completes, the PostgreSQL projection and durable checkpoint commit atomically; the next poll continues from the committed projection cursor. If the process dies before commit, the transaction rolls back and the record is replayed. If a handler remains blocked beyond `max.poll.interval.ms`, Kafka may remove the consumer from the group and assign the partition to another instance. The durable PostgreSQL cursor remains authoritative, so the new owner seeks from the persisted offset and can safely replay an uncommitted record. The timeout does not forcibly cancel listener code. A permanently blocked listener in a single-instance deployment still requires application/container recovery; group reassignment only helps when another instance is available.

Keep `ACCOUNT_STATE_KAFKA_MAX_POLL_INTERVAL_MS` greater than `ACCOUNT_STATE_KAFKA_CONSUMER_PROCESSING_TIMEOUT`. Keep `ACCOUNT_STATE_KAFKA_MAX_POLL_RECORDS` at 1 for the current sequential record listener unless the processing-time budget is recalculated for a larger batch.
