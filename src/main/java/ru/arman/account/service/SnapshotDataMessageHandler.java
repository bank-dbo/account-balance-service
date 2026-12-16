package ru.arman.account.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressId;
import ru.arman.account.entity.ProjectionSnapshotPartitionId;
import ru.arman.account.messaging.event.AccountStateSnapshotEvent;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.ProjectionSnapshotPartitionRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;

@Service
@RequiredArgsConstructor
public class SnapshotDataMessageHandler {
    private final ObjectMapper objectMapper;
    private final AccountProjectionService projectionService;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionSnapshotRequestRepository requestRepository;
    private final ProjectionSnapshotPartitionRepository partitionRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final SnapshotChecksumCalculator checksumCalculator;
    private final SnapshotManifestValidationService validationService;

    @Transactional
    public void process(UUID generationId, ConsumerRecord<String, JsonNode> record) {
        var progressId = new ProjectionGenerationPartitionProgressId(
                generationId, record.topic(), record.partition());
        var progress = progressRepository.findById(progressId)
                .orElseThrow(() -> new IllegalStateException("Snapshot data progress is not initialized"));

        if (record.offset() < progress.getNextOffsetToProcess()) {
            return;
        }
        if (record.value() == null || !record.value().isObject()
                || !"ACCOUNT_STATE_SNAPSHOT".equals(record.value().path("messageType").asText())) {
            throw new IllegalArgumentException("Snapshot data topic accepts only ACCOUNT_STATE_SNAPSHOT records");
        }

        AccountStateSnapshotEvent event =
                objectMapper.convertValue(record.value(), AccountStateSnapshotEvent.class);
        if (event.requestId() == null || event.snapshotId() == null || event.accountId() == null
                || event.eventId() == null || !event.accountId().toString().equals(record.key())) {
            throw new IllegalArgumentException("Snapshot record key or identifiers are invalid");
        }

        var request = requestRepository.findById(event.requestId()).orElse(null);
        if (request == null || !generationId.equals(request.getGenerationId())
                || "FAILED".equals(request.getStatus()) || "EXPIRED".equals(request.getStatus())) {
            projectionService.advanceControlEventProgress(
                    generationId, record.topic(), record.partition(), record.offset());
            return;
        }

        ProjectionGenerationEntity generation = generationRepository.findById(generationId)
                .orElseThrow(() -> new IllegalStateException("Projection generation does not exist"));
        SnapshotGenerationPolicy.assertAllowed(generation, request);
        if (generation.getSnapshotId() != null
                && !generation.getSnapshotId().equals(event.snapshotId().toString())) {
            throw new IllegalArgumentException("Snapshot data snapshotId does not match the active request");
        }
        if (generation.getSnapshotId() == null) {
            // Data and control are separate topics; the first data record may arrive before SNAPSHOT_STARTED.
            generation.setSnapshotId(event.snapshotId().toString());
            generationRepository.save(generation);
        }

        var partitionId = new ProjectionSnapshotPartitionId(event.requestId(), record.partition());
        var snapshotPartition = partitionRepository.findById(partitionId)
                .orElseThrow(() -> new IllegalStateException(
                        "Snapshot partition progress was not initialized before request publication"));

        if (record.offset() < snapshotPartition.getStartOffset()) {
            projectionService.advanceControlEventProgress(
                    generationId, record.topic(), record.partition(), record.offset());
            return;
        }
        if (snapshotPartition.getEndOffsetExclusive() != null
                && record.offset() >= snapshotPartition.getEndOffsetExclusive()) {
            projectionService.advanceControlEventProgress(
                    generationId, record.topic(), record.partition(), record.offset());
            return;
        }

        projectionService.applyAccountStateSnapshot(
                event, generationId, record.topic(), record.partition(), record.offset());
        // Keep the managed progress entity in sync with the native monotonic update performed
        // by AccountProjectionService so validation in this transaction sees the new watermark.
        progress.setNextOffsetToProcess(Math.max(
                progress.getNextOffsetToProcess(), Math.addExact(record.offset(), 1L)));

        String previousChecksum = snapshotPartition.getActualChecksum();
        if (previousChecksum == null) {
            previousChecksum = checksumCalculator.initialChecksum();
        }
        snapshotPartition.setActualChecksum(checksumCalculator.append(previousChecksum, record.value()));
        snapshotPartition.setActualRecordCount(Math.addExact(snapshotPartition.getActualRecordCount(), 1L));
        snapshotPartition.setValidationStatus("PROCESSING");
        partitionRepository.save(snapshotPartition);

        validationService.validatePartition(generationId, event.requestId(), record.partition());
    }
}
