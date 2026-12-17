package ru.arman.account.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import ru.arman.account.messaging.consumer.ProjectionPartitionCheckpointGuard;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity.DltFailureId;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.repository.ProjectionGenerationDltFailureRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Slf4j
@Service
@RequiredArgsConstructor
public class ProjectionDltFailureService {
    private static final String UNRESOLVED = "UNRESOLVED";
    private static final String ACTIVE = "ACTIVE";
    private static final String DEGRADED = "DEGRADED";
    private static final String DLT_HEALTH_REASON_PREFIX = "DLT:";

    private final PostgresLockTimeoutConfigurer lockTimeoutConfigurer;
    private final ProjectionGenerationDltFailureRepository failureRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionPartitionCheckpointGuard checkpointGuard;
    private final ObjectMapper objectMapper;

    @Transactional
    public void recordFailure(
            java.util.UUID generationId,
            ConsumerRecord<?, ?> record,
            Exception exception
    ) {
        if (generationId == null || record == null || exception == null) {
            throw new IllegalArgumentException("Generation, Kafka record and exception are required");
        }

        lockTimeoutConfigurer.apply();
        ProjectionGenerationEntity generation = generationRepository.findByIdForUpdate(generationId)
                .orElseThrow(() -> new IllegalStateException(
                        "Projection generation does not exist: " + generationId));

        DltFailureId id = new DltFailureId(
                generationId,
                record.topic(),
                record.partition(),
                record.offset()
        );

        ProjectionGenerationDltFailureEntity failure = failureRepository.findByIdForUpdate(id)
                .orElseGet(() -> {
                    ProjectionGenerationDltFailureEntity created = new ProjectionGenerationDltFailureEntity();
                    created.setId(id);
                    return created;
                });

        // DLT publication is at-least-once. A duplicate publication of a record
        // already repaired/replayed must not reopen its resolved incident.
        if ("RESOLVED".equals(failure.getStatus())) {
            log.info("Ignoring duplicate DLT publication for an already resolved record: generation={}, topic={}, partition={}, offset={}",
                    generationId, record.topic(), record.partition(), record.offset());
            return;
        }

        failure.setExceptionType(truncate(exception.getClass().getName(), 500));
        failure.setExceptionMessage(truncate(rootCauseMessage(exception), 4000));
        failure.setRecordKey(serializeKey(record.key()));
        failure.setRecordPayload(serializePayload(record.value()));
        failure.setRecordHeaders(serializeHeaders(record));
        failure.setStatus(UNRESOLVED);
        failure.setLastSeenAt(Instant.now());
        failureRepository.save(failure);

        if (ACTIVE.equals(generation.getStatus())) {
            boolean wasHealthy = "HEALTHY".equals(generation.getHealthStatus());
            generation.setHealthStatus(DEGRADED);
            // Do not replace an existing non-DLT degradation reason. It may represent
            // an independent incident that must survive DLT recovery.
            if (wasHealthy && (generation.getHealthReason() == null
                    || generation.getHealthReason().startsWith(DLT_HEALTH_REASON_PREFIX))) {
                generation.setHealthReason(DLT_HEALTH_REASON_PREFIX
                        + " unresolved Kafka record at "
                        + record.topic() + ":" + record.partition() + "@" + record.offset());
            } else if (generation.getHealthReason() != null
                    && generation.getHealthReason().startsWith(DLT_HEALTH_REASON_PREFIX)) {
                generation.setHealthReason(DLT_HEALTH_REASON_PREFIX
                        + " unresolved Kafka record at "
                        + record.topic() + ":" + record.partition() + "@" + record.offset());
            }
            generationRepository.save(generation);
        }

        // Keep the partition checkpoint blocked until every DLT record in this
        // partition is replayed. Apply the in-memory guard only after the DB commit.
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                checkpointGuard.markDltUnresolved(generationId, record.topic(), record.partition());
            }
        });

        log.warn(
                "Kafka record marked as unresolved DLT failure: generation={}, topic={}, partition={}, offset={}",
                generationId, record.topic(), record.partition(), record.offset()
        );
    }

    private String serializeKey(Object key) {
        if (key == null) {
            return null;
        }
        if (key instanceof byte[] bytes) {
            return "base64:" + Base64.getEncoder().encodeToString(bytes);
        }
        return String.valueOf(key);
    }

    private String serializePayload(Object payload) {
        if (payload == null) {
            return null;
        }
        if (payload instanceof byte[] bytes) {
            return "base64:" + Base64.getEncoder().encodeToString(bytes);
        }
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Could not preserve original Kafka payload", exception);
        }
    }

    private String serializeHeaders(ConsumerRecord<?, ?> record) {
        List<Map<String, String>> headers = new ArrayList<>();
        for (Header header : record.headers()) {
            byte[] value = header.value();
            headers.add(Map.of(
                    "key", header.key(),
                    "valueBase64", value == null ? "" : Base64.getEncoder().encodeToString(value),
                    "isNull", Boolean.toString(value == null)
            ));
        }
        try {
            return objectMapper.writeValueAsString(headers);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Could not preserve original Kafka headers", exception);
        }
    }

    private String rootCauseMessage(Throwable throwable) {
        Throwable root = throwable;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getMessage() == null ? root.getClass().getName() : root.getMessage();
    }

    private String truncate(String value, int maxLength) {
        if (value == null || value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength);
    }
}
