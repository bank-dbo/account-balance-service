package ru.arman.account.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity.DltFailureId;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.messaging.consumer.AccountProjectionEventConsumer;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.repository.ProjectionGenerationDltFailureRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Service
@RequiredArgsConstructor
public class ProjectionDltReplayService {
    private static final String UNRESOLVED = "UNRESOLVED";
    private static final String RESOLVED = "RESOLVED";
    private static final String ACTIVE = "ACTIVE";
    private static final String BUILDING = "BUILDING";
    private static final String SNAPSHOT_REQUESTED = "SNAPSHOT_REQUESTED";
    private static final String SNAPSHOT_LOADING = "SNAPSHOT_LOADING";
    private static final String SNAPSHOT_VALIDATING = "SNAPSHOT_VALIDATING";
    private static final String CATCHING_UP = "CATCHING_UP";
    private static final String READY_TO_ACTIVATE = "READY_TO_ACTIVATE";

    private final ProjectionGenerationDltFailureRepository failureRepository;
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
            UUID generationId,
            String topic,
            int partition,
            long offset
    ) {
        if (generationId == null || topic == null || topic.isBlank() || partition < 0 || offset < 0) {
            throw new IllegalArgumentException("Generation and original Kafka record position are required");
        }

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

        ProjectionGenerationEntity generation = generationRepository.findByIdForUpdate(generationId)
                .orElseThrow(() -> new IllegalArgumentException("Projection generation not found: " + generationId));
        boolean building = switch (generation.getStatus()) {
            case ACTIVE -> false;
            case BUILDING, SNAPSHOT_REQUESTED, SNAPSHOT_LOADING, SNAPSHOT_VALIDATING,
                    CATCHING_UP, READY_TO_ACTIVATE -> true;
            default -> throw new IllegalStateException(
                    "DLT replay is not allowed for generation status " + generation.getStatus());
        };

        String payload = failure.getRecordPayload();
        if (payload == null || payload.startsWith("base64:")) {
            throw new IllegalStateException(
                    "Original DLT payload is not available as JSON; manual audited repair is required");
        }

        JsonNode value;
        try {
            value = objectMapper.readTree(payload);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Stored DLT payload is not valid JSON; manual audited repair is required",
                    exception);
        }
        if (value == null || !value.isObject()) {
            throw new IllegalStateException("Stored DLT payload is not a JSON object; manual audited repair is required");
        }

        String key = failure.getRecordKey();
        if (key != null && key.startsWith("base64:")) {
            throw new IllegalStateException(
                    "Original DLT key is binary; this event requires an explicit audited repair");
        }

        ConsumerRecord<String, JsonNode> originalRecord = new ConsumerRecord<>(
                topic,
                partition,
                offset,
                key,
                value
        );

        // The projection update, processed-event ledger, partition progress and DLT resolution
        // participate in the same database transaction.
        eventConsumer.consume(generationId, building, originalRecord);

        failure.setStatus(RESOLVED);
        failure.setResolvedAt(Instant.now());
        failure.setResolutionNote("Successfully replayed by an authorized operator");
        ProjectionGenerationDltFailureEntity resolvedFailure = failureRepository.save(failure);

        // Do not release the consumer's checkpoint guard until the database transaction commits.
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                containerManager.markPartitionRecovered(generationId, topic, partition);
            }
        });
        return resolvedFailure;
    }
}
