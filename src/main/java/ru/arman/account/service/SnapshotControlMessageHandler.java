package ru.arman.account.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressId;
import ru.arman.account.entity.ProjectionSnapshotManifestEntity;
import ru.arman.account.entity.ProjectionSnapshotPartitionEntity;
import ru.arman.account.entity.ProjectionSnapshotPartitionId;
import ru.arman.account.entity.ProjectionSnapshotRequestEntity;
import ru.arman.account.messaging.event.SnapshotControlMessage;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.ProjectionSnapshotManifestRepository;
import ru.arman.account.repository.ProjectionSnapshotPartitionRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;

@Service
@RequiredArgsConstructor
public class SnapshotControlMessageHandler {
    private static final String ABS = "ABS";
    private static final String CHECKSUM_ALGORITHM = "SHA-256-CHAIN-V1";

    private final ObjectMapper objectMapper;
    private final ProjectionSnapshotRequestRepository requestRepository;
    private final ProjectionSnapshotManifestRepository manifestRepository;
    private final ProjectionSnapshotPartitionRepository partitionRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionGenerationService generationService;
    private final SnapshotManifestValidationService validationService;

    @Value("${app.kafka.topics.account-state-snapshot-data:account-state-snapshot-data}")
    private String snapshotDataTopic;

    @Transactional
    public void process(UUID generationId, ConsumerRecord<String, JsonNode> record) {
        ProjectionGenerationPartitionProgressId progressId =
                new ProjectionGenerationPartitionProgressId(generationId, record.topic(), record.partition());
        var progress = progressRepository.findById(progressId)
                .orElseThrow(() -> new IllegalStateException(
                        "Snapshot control progress is not initialized for generation " + generationId));

        long expectedOffset = progress.getNextOffsetToProcess();
        if (record.offset() < expectedOffset) {
            return;
        }
        if (record.value() == null || !record.value().isObject()) {
            throw new IllegalArgumentException("Snapshot control message must be a JSON object");
        }
        SnapshotControlMessage message =
                objectMapper.convertValue(record.value(), SnapshotControlMessage.class);
        if (message.requestId() == null || message.messageType() == null) {
            throw new IllegalArgumentException("Snapshot control message requires requestId and messageType");
        }
        ProjectionSnapshotRequestEntity request =
                requestRepository.findById(message.requestId()).orElse(null);
        if (request != null && generationId.equals(request.getGenerationId())
                && !"FAILED".equals(request.getStatus()) && !"EXPIRED".equals(request.getStatus())) {
            ProjectionGenerationEntity generation = generationRepository.findById(generationId)
                    .orElseThrow(() -> new IllegalStateException("Projection generation does not exist"));
            SnapshotGenerationPolicy.assertAllowed(generation, request);
            validateEnvelope(message, request, record);
            switch (message.messageType()) {
                case "SNAPSHOT_STARTED" -> handleStarted(request, message);
                case "SNAPSHOT_COMPLETED" -> handleCompleted(request, message);
                case "SNAPSHOT_FAILED" -> handleFailed(request, message);
                default -> throw new IllegalArgumentException(
                        "Unsupported snapshot control message type: " + message.messageType());
            }
        }
        // Messages for other requests are expected on the shared control topic.

        progressRepository.advanceProgress(
                generationId, record.topic(), record.partition(), record.offset() + 1);
    }

    private void validateEnvelope(
            SnapshotControlMessage message,
            ProjectionSnapshotRequestEntity request,
            ConsumerRecord<String, JsonNode> record
    ) {
        if (message.schemaVersion() != 1) {
            throw new IllegalArgumentException("Unsupported snapshot control schemaVersion: "
                    + message.schemaVersion());
        }
        if (!ABS.equals(message.sourceSystem())) {
            throw new IllegalArgumentException("Snapshot control sourceSystem must be ABS");
        }
        if (!request.getRequestId().toString().equals(record.key())) {
            throw new IllegalArgumentException("Snapshot control Kafka key must equal requestId");
        }
        if (!request.getScope().equals(message.scope())) {
            throw new IllegalArgumentException("Snapshot control scope does not match the request");
        }
    }

    private void handleStarted(
            ProjectionSnapshotRequestEntity request,
            SnapshotControlMessage message
    ) {
        if (message.snapshotId() == null || message.startedAt() == null || message.expiresAt() == null
                || !message.expiresAt().isAfter(message.startedAt())) {
            throw new IllegalArgumentException("SNAPSHOT_STARTED has invalid snapshotId or timestamps");
        }
        ProjectionGenerationEntity generation = generationRepository.findById(request.getGenerationId())
                .orElseThrow(() -> new IllegalStateException("Projection generation does not exist"));
        if (generation.getSnapshotId() != null
                && !generation.getSnapshotId().equals(message.snapshotId().toString())) {
            throw new IllegalStateException("Snapshot ID changed for request " + request.getRequestId());
        }
        if ("STARTED".equals(request.getStatus()) || "COMPLETED".equals(request.getStatus())) {
            if (!java.util.Objects.equals(request.getStartedAt(), message.startedAt())
                    || !java.util.Objects.equals(request.getExpiresAt(), message.expiresAt())) {
                throw new IllegalStateException("SNAPSHOT_STARTED metadata changed for request "
                        + request.getRequestId());
            }
            return;
        }
        if (!"PUBLISHED".equals(request.getStatus()) && !"PENDING".equals(request.getStatus())) {
            throw new IllegalStateException("SNAPSHOT_STARTED received while request status is "
                    + request.getStatus());
        }
        request.setStatus("STARTED");
        request.setStartedAt(message.startedAt());
        request.setExpiresAt(message.expiresAt());
        request.setUpdatedAt(Instant.now());
        requestRepository.save(request);

        if ("SNAPSHOT_REQUESTED".equals(generation.getStatus())) {
            generation.setStatus("SNAPSHOT_LOADING");
        } else if (!"ACTIVE".equals(generation.getStatus())
                && !"SNAPSHOT_LOADING".equals(generation.getStatus())) {
            throw new IllegalStateException("Cannot start snapshot for generation status "
                    + generation.getStatus());
        }
        // Initial generation remains ACTIVE while its first projection is loaded.
        generation.setSnapshotId(message.snapshotId().toString());
        generation.setSnapshotExpiresAt(message.expiresAt());
        generationRepository.save(generation);
    }

    private void handleCompleted(
            ProjectionSnapshotRequestEntity request,
            SnapshotControlMessage message
    ) {
        if (!"STARTED".equals(request.getStatus()) && !"COMPLETED".equals(request.getStatus())) {
            throw new IllegalStateException("SNAPSHOT_COMPLETED received before SNAPSHOT_STARTED");
        }
        ProjectionGenerationEntity generation = generationRepository.findById(request.getGenerationId())
                .orElseThrow(() -> new IllegalStateException("Projection generation does not exist"));
        if (message.snapshotId() == null || !message.snapshotId().toString().equals(generation.getSnapshotId())) {
            throw new IllegalArgumentException("SNAPSHOT_COMPLETED snapshotId does not match request");
        }
        if (!snapshotDataTopic.equals(message.dataTopic())) {
            throw new IllegalArgumentException("Snapshot manifest dataTopic does not match configured topic");
        }
        if (message.totalAccounts() == null || message.totalAccounts() < 0
                || message.partitionCount() == null || message.partitionCount() <= 0
                || message.completedAt() == null || message.expiresAt() == null
                || request.getStartedAt() == null || !message.completedAt().isAfter(request.getStartedAt())
                || !message.expiresAt().isAfter(message.completedAt())
                || (request.getExpiresAt() != null && !request.getExpiresAt().equals(message.expiresAt()))
                || !CHECKSUM_ALGORITHM.equals(message.checksumAlgorithm())) {
            throw new IllegalArgumentException("SNAPSHOT_COMPLETED contains invalid manifest metadata");
        }
        if (message.partitions() == null || message.partitions().size() != message.partitionCount()) {
            throw new IllegalArgumentException("Snapshot manifest partitionCount does not match partitions list");
        }

        Map<Integer, Long> starts = request.getSnapshotDataStartOffsets();
        if (starts == null || starts.size() != message.partitionCount()) {
            throw new IllegalStateException("Captured snapshot data offsets do not match manifest partition count");
        }

        Set<Integer> seen = new HashSet<>();
        long manifestRecordCount = 0L;
        for (SnapshotControlMessage.PartitionManifest item : message.partitions()) {
            if (item == null || item.partition() < 0 || !seen.add(item.partition())) {
                throw new IllegalArgumentException("Snapshot manifest contains an invalid or duplicate partition");
            }
            Long startOffset = starts.get(item.partition());
            if (startOffset == null || item.endOffsetExclusive() < startOffset
                    || item.recordCount() < 0
                    || (item.recordCount() == 0 && item.endOffsetExclusive() != startOffset)
                    || (item.recordCount() > 0 && item.endOffsetExclusive() <= startOffset)
                    || item.checksum() == null || !item.checksum().matches("(?i)^[0-9a-f]{64}$")) {
                throw new IllegalArgumentException("Snapshot manifest has invalid offsets/count/checksum for partition "
                        + item.partition());
            }
            manifestRecordCount = Math.addExact(manifestRecordCount, item.recordCount());
        }
        if (manifestRecordCount != message.totalAccounts()) {
            throw new IllegalArgumentException("Snapshot manifest totalAccounts does not equal partition record counts");
        }
        if (seen.size() != starts.size()) {
            throw new IllegalArgumentException("Snapshot manifest does not cover every captured data partition");
        }

        ProjectionSnapshotManifestEntity existing = manifestRepository.findById(request.getRequestId()).orElse(null);
        if (existing != null) {
            assertDuplicateManifestMatches(request, message, existing, starts);
            for (SnapshotControlMessage.PartitionManifest item : message.partitions()) {
                validationService.validatePartition(request.getGenerationId(), request.getRequestId(), item.partition());
            }
            return;
        }

        ProjectionSnapshotManifestEntity manifest = new ProjectionSnapshotManifestEntity();
        manifest.setRequestId(request.getRequestId());
        manifest.setSnapshotId(message.snapshotId());
        manifest.setDataTopic(message.dataTopic());
        manifest.setTotalAccounts(message.totalAccounts());
        manifest.setPartitionCount(message.partitionCount());
        manifest.setChecksumAlgorithm(message.checksumAlgorithm());
        manifest.setCompletedAt(message.completedAt());
        manifest.setExpiresAt(message.expiresAt());
        manifestRepository.save(manifest);

        for (SnapshotControlMessage.PartitionManifest item : message.partitions()) {
            ProjectionSnapshotPartitionId partitionId =
                    new ProjectionSnapshotPartitionId(request.getRequestId(), item.partition());
            ProjectionSnapshotPartitionEntity partition = partitionRepository.findById(partitionId)
                    .orElseThrow(() -> new IllegalStateException(
                            "Snapshot partition progress was not initialized before request publication"));
            if (!starts.get(item.partition()).equals(partition.getStartOffset())) {
                throw new IllegalStateException("Snapshot partition start offset changed after request publication");
            }
            partition.setEndOffsetExclusive(item.endOffsetExclusive());
            partition.setExpectedRecordCount(item.recordCount());
            partition.setExpectedChecksum(item.checksum().toLowerCase());
            partition.setValidationStatus("PROCESSING");
            partitionRepository.save(partition);
        }

        request.setStatus("COMPLETED");
        request.setCompletedAt(message.completedAt());
        request.setExpiresAt(message.expiresAt());
        request.setUpdatedAt(Instant.now());
        requestRepository.save(request);

        generation.setSnapshotExpiresAt(message.expiresAt());
        generationRepository.save(generation);
        for (SnapshotControlMessage.PartitionManifest item : message.partitions()) {
            validationService.validatePartition(request.getGenerationId(), request.getRequestId(), item.partition());
        }
        // Completion of the control stream is not completion of snapshot loading.
        // The data consumer validates offsets, counts and checksums before advancing lifecycle.
    }

    private void assertDuplicateManifestMatches(
            ProjectionSnapshotRequestEntity request,
            SnapshotControlMessage message,
            ProjectionSnapshotManifestEntity existing,
            Map<Integer, Long> starts
    ) {
        if (!java.util.Objects.equals(existing.getSnapshotId(), message.snapshotId())
                || !java.util.Objects.equals(existing.getDataTopic(), message.dataTopic())
                || !java.util.Objects.equals(existing.getTotalAccounts(), message.totalAccounts())
                || !java.util.Objects.equals(existing.getPartitionCount(), message.partitionCount())
                || !java.util.Objects.equals(existing.getChecksumAlgorithm(), message.checksumAlgorithm())
                || !java.util.Objects.equals(existing.getCompletedAt(), message.completedAt())
                || !java.util.Objects.equals(existing.getExpiresAt(), message.expiresAt())) {
            throw new IllegalStateException("Repeated SNAPSHOT_COMPLETED changed manifest metadata for request "
                    + request.getRequestId());
        }

        for (SnapshotControlMessage.PartitionManifest item : message.partitions()) {
            var stored = partitionRepository.findById(
                            new ProjectionSnapshotPartitionId(request.getRequestId(), item.partition()))
                    .orElseThrow(() -> new IllegalStateException(
                            "Stored snapshot partition is missing for request " + request.getRequestId()));
            if (!java.util.Objects.equals(stored.getStartOffset(), starts.get(item.partition()))
                    || !java.util.Objects.equals(stored.getEndOffsetExclusive(), item.endOffsetExclusive())
                    || !java.util.Objects.equals(stored.getExpectedRecordCount(), item.recordCount())
                    || stored.getExpectedChecksum() == null
                    || !stored.getExpectedChecksum().equalsIgnoreCase(item.checksum())) {
                throw new IllegalStateException("Repeated SNAPSHOT_COMPLETED changed partition manifest for "
                        + request.getRequestId() + ", partition " + item.partition());
            }
        }
    }

    private void handleFailed(
            ProjectionSnapshotRequestEntity request,
            SnapshotControlMessage message
    ) {
        String reason = message.failureReason() == null || message.failureReason().isBlank()
                ? "ABS snapshot export failed"
                : message.failureReason();
        if (reason.length() > 4000) {
            reason = reason.substring(0, 4000);
        }

        if ("FAILED".equals(request.getStatus())) {
            return;
        }
        if ("COMPLETED".equals(request.getStatus())) {
            throw new IllegalStateException("SNAPSHOT_FAILED received after SNAPSHOT_COMPLETED");
        }

        request.setStatus("FAILED");
        request.setFailureReason(reason);
        request.setUpdatedAt(Instant.now());
        requestRepository.save(request);

        ProjectionGenerationEntity generation = generationRepository.findById(request.getGenerationId())
                .orElseThrow(() -> new IllegalStateException("Projection generation does not exist"));
        if ("ACTIVE".equals(generation.getStatus())) {
            if (!"DEGRADED".equals(generation.getHealthStatus())
                    || generation.getHealthReason() == null
                    || generation.getHealthReason().startsWith("SNAPSHOT:")) {
                generation.setHealthReason("SNAPSHOT: " + reason);
            }
            generation.setHealthStatus("DEGRADED");
            generation.setLastError(reason);
            generationRepository.save(generation);
        } else if (!"FAILED".equals(generation.getStatus())) {
            generationService.failGeneration(generation.getGenerationId(), reason);
        }
    }
}
