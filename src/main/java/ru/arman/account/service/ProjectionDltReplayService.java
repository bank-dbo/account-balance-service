package ru.arman.account.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity.DltFailureId;
import ru.arman.account.entity.ProjectionGenerationDltRepairEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.messaging.consumer.AccountProjectionEventConsumer;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.repository.ProjectionGenerationDltFailureRepository;
import ru.arman.account.repository.ProjectionGenerationDltRepairRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Service
@RequiredArgsConstructor
@Slf4j
public class ProjectionDltReplayService {
    private static final String UNRESOLVED = "UNRESOLVED";
    private static final String RESOLVED = "RESOLVED";
    private static final String ACTIVE = "ACTIVE";
    private static final String HEALTHY = "HEALTHY";
    private static final String DEGRADED = "DEGRADED";
    private static final String DLT_HEALTH_REASON_PREFIX = "DLT:";
    private static final String BUILDING = "BUILDING";
    private static final String SNAPSHOT_REQUESTED = "SNAPSHOT_REQUESTED";
    private static final String SNAPSHOT_LOADING = "SNAPSHOT_LOADING";
    private static final String SNAPSHOT_VALIDATING = "SNAPSHOT_VALIDATING";
    private static final String CATCHING_UP = "CATCHING_UP";
    private static final String READY_TO_ACTIVATE = "READY_TO_ACTIVATE";

    private final PostgresLockTimeoutConfigurer lockTimeoutConfigurer;
    private final ProjectionGenerationDltFailureRepository failureRepository;
    private final ProjectionGenerationDltRepairRepository repairRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final AccountProjectionEventConsumer eventConsumer;
    private final ProjectionGenerationKafkaContainerManager containerManager;
    private final ObjectMapper objectMapper;

    @Transactional(readOnly = true)
    public List<ProjectionGenerationDltFailureEntity> findUnresolved(UUID generationId) {
        return failureRepository.findAllByIdGenerationIdAndStatus(generationId, UNRESOLVED);
    }

    @Transactional
    public ProjectionGenerationDltFailureEntity replay(
            UUID generationId, String topic, int partition, long offset
    ) {
        return replayInternal(generationId, topic, partition, offset, null, null, null);
    }

    @Transactional
    public ProjectionGenerationDltFailureEntity replayRepaired(
            UUID generationId,
            String topic,
            int partition,
            long offset,
            UUID repairId
    ) {
        ProjectionGenerationDltRepairEntity repair = repairRepository.findByRepairIdAndGenerationId(
                        repairId, generationId)
                .orElseThrow(() -> new IllegalArgumentException("DLT repair audit record not found: " + repairId));
        if (!"SUBMITTED".equals(repair.getStatus())
                || !topic.equals(repair.getTopic())
                || partition != repair.getPartitionId()
                || offset != repair.getRecordOffset()) {
            throw new IllegalStateException("DLT repair audit record does not match the requested failure");
        }

        ProjectionGenerationDltFailureEntity result = replayInternal(
                generationId, topic, partition, offset,
                repair.getReplacementRecordKey(), repair.getReplacementRecordPayload(), repairId);

        repair.setStatus("APPLIED");
        repair.setCompletedAt(Instant.now());
        repair.setFailureMessage(null);
        repairRepository.save(repair);
        return result;
    }

    private ProjectionGenerationDltFailureEntity replayInternal(
            UUID generationId,
            String topic,
            int partition,
            long offset,
            String replacementKey,
            String replacementPayload,
            UUID repairId
    ) {
        if (generationId == null || topic == null || topic.isBlank() || partition < 0 || offset < 0) {
            throw new IllegalArgumentException("Generation and original Kafka record position are required");
        }

        lockTimeoutConfigurer.apply();

        // Always lock the generation before the DLT row. Failure recording uses the same
        // lock order, preventing a generation-row/DLT-row deadlock during concurrent recovery.
        ProjectionGenerationEntity generation = generationRepository.findByIdForUpdate(generationId)
                .orElseThrow(() -> new IllegalArgumentException("Projection generation not found: " + generationId));

        DltFailureId failureId = new DltFailureId(generationId, topic, partition, offset);
        ProjectionGenerationDltFailureEntity failure = failureRepository.findByIdForUpdate(failureId)
                .orElseThrow(() -> new IllegalArgumentException("DLT failure was not found: " + failureId));

        if (!UNRESOLVED.equals(failure.getStatus())) {
            throw new IllegalStateException("DLT failure is not unresolved: " + failure.getStatus());
        }

        long earlierFailures = failureRepository.countEarlierFailures(
                generationId, topic, partition, UNRESOLVED, offset);
        if (earlierFailures > 0) {
            throw new IllegalStateException(
                    "Replay earlier unresolved DLT records in the same Kafka partition first");
        }
        boolean building = switch (generation.getStatus()) {
            case ACTIVE -> false;
            case BUILDING, SNAPSHOT_REQUESTED, SNAPSHOT_LOADING, SNAPSHOT_VALIDATING,
                    CATCHING_UP, READY_TO_ACTIVATE -> true;
            default -> throw new IllegalStateException(
                    "DLT replay is not allowed for generation status " + generation.getStatus());
        };

        String payload = replacementPayload == null ? failure.getRecordPayload() : replacementPayload;
        String key = replacementPayload == null ? failure.getRecordKey() : replacementKey;
        if (payload == null || payload.startsWith("base64:")) {
            throw new IllegalStateException("A valid replacement JSON payload is required for this DLT record");
        }

        JsonNode value;
        try {
            value = objectMapper.readTree(payload);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("DLT payload is not valid JSON", exception);
        }
        if (value == null || !value.isObject()) {
            throw new IllegalStateException("DLT payload must be a JSON object");
        }
        if (key != null && key.startsWith("base64:")) {
            throw new IllegalStateException("A valid replacement string key is required for this DLT record");
        }
        String eventAccountId = value.path("accountId").asText(null);
        if (eventAccountId == null || !eventAccountId.equals(key)) {
            throw new IllegalStateException(
                    "Kafka record key must match accountId in the repaired account-state event");
        }

        ConsumerRecord<String, JsonNode> originalRecord = new ConsumerRecord<>(
                topic, partition, offset, key, value);
        eventConsumer.consume(generationId, building, originalRecord);

        failure.setStatus(RESOLVED);
        failure.setResolvedAt(Instant.now());
        failure.setResolutionNote(repairId == null
                ? "Successfully replayed by an authorized operator"
                : "Successfully replayed after audited payload repair " + repairId);
        ProjectionGenerationDltFailureEntity resolvedFailure = failureRepository.save(failure);
        long remainingGenerationFailures =
                failureRepository.countByIdGenerationIdAndStatus(generationId, UNRESOLVED);

        if (ACTIVE.equals(generation.getStatus())
                && remainingGenerationFailures == 0
                && DEGRADED.equals(generation.getHealthStatus())
                && generation.getHealthReason() != null
                && generation.getHealthReason().startsWith(DLT_HEALTH_REASON_PREFIX)) {
            generation.setHealthStatus(HEALTHY);
            generation.setHealthReason(null);
            generationRepository.save(generation);
        }

        // After the DLT resolution commits, advance at least beyond this source
        // offset, but never beyond the next unresolved DLT record in this partition.
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                try {
                    containerManager.markPartitionRecovered(generationId, topic, partition, offset);
                } catch (RuntimeException exception) {
                    // The DLT resolution and projection update are already committed.
                    // Do not report the audited repair as failed because only the
                    // secondary cursor refresh failed; idle-position reconciliation
                    // will refresh the in-memory DLT guard from PostgreSQL.
                    log.error("DLT replay committed but partition cursor recovery failed: generation={}, topic={}, partition={}, offset={}",
                            generationId, topic, partition, offset, exception);
                }
            }
        });
        return resolvedFailure;
    }
}
