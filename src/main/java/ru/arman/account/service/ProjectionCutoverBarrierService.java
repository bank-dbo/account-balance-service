package ru.arman.account.service;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.time.Instant;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.AccountSyncPartitionStateEntity;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.entity.ProjectionGenerationBarrierRegistrationEntity;
import ru.arman.account.entity.ProjectionGenerationBarrierRegistrationId;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.entity.ProjectionGenerationCutoverRequestEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionBarrierEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionBarrierId;
import ru.arman.account.repository.AccountSyncPartitionStateRepository;
import ru.arman.account.repository.AccountSyncStateRepository;
import ru.arman.account.repository.ProjectionGenerationBarrierRegistrationRepository;
import ru.arman.account.repository.ProjectionGenerationCutoverRequestRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionBarrierRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Slf4j
@Service
@RequiredArgsConstructor
public class ProjectionCutoverBarrierService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String ABS = "ABS";
    private static final String CUTOVER_BARRIER = "CUTOVER_BARRIER";
    private static final String CATCHING_UP = "CATCHING_UP";
    private static final String READY_TO_ACTIVATE = "READY_TO_ACTIVATE";

    private final AccountSyncStateRepository syncStateRepository;
    private final AccountSyncPartitionStateRepository syncPartitionRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationCutoverRequestRepository cutoverRequestRepository;
    private final ProjectionGenerationBarrierRegistrationRepository registrationRepository;
    private final ProjectionGenerationPartitionBarrierRepository barrierRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;

    @Transactional
    public ProjectionGenerationCutoverRequestEntity prepareCutoverRequest(UUID generationId) {
        ProjectionGenerationEntity generation = generationRepository.findByIdForUpdate(generationId)
                .orElseThrow(() -> new IllegalArgumentException("Projection generation not found: " + generationId));
        if (!CATCHING_UP.equals(generation.getStatus())) {
            throw new IllegalStateException("Cutover barrier can only be requested while generation is CATCHING_UP");
        }

        ProjectionGenerationCutoverRequestEntity existing = cutoverRequestRepository.findById(generationId)
                .orElse(null);
        if (existing != null) {
            return existing;
        }

        AccountSyncStateEntity syncState = syncStateRepository
                .findBySyncNameAndGenerationId(SYNC_NAME, generationId)
                .orElseThrow(() -> new IllegalStateException("Snapshot sync state is missing"));
        requireText(syncState.getSnapshotId(), "snapshotId");
        requireText(syncState.getKafkaTopic(), "kafkaTopic");

        List<Integer> expectedPartitions = syncPartitionRepository.findAll().stream()
                .filter(row -> SYNC_NAME.equals(row.getId().getSyncName())
                        && generationId.equals(row.getId().getGenerationId())
                        && syncState.getKafkaTopic().equals(row.getId().getTopic()))
                .map(row -> row.getId().getPartitionId())
                .sorted()
                .toList();
        if (expectedPartitions.isEmpty()) {
            throw new IllegalStateException("Snapshot Kafka partition set is empty");
        }

        ProjectionGenerationCutoverRequestEntity request = new ProjectionGenerationCutoverRequestEntity();
        request.setGenerationId(generationId);
        request.setSnapshotId(syncState.getSnapshotId());
        request.setCutoverRequestId(UUID.randomUUID().toString());
        request.setKafkaTopic(syncState.getKafkaTopic());
        request.setStatus("REQUESTED");
        request = cutoverRequestRepository.saveAndFlush(request);

        // Register request identity before calling ABS. Kafka may deliver the
        // barrier before the gRPC response is received.
        for (Integer partition : expectedPartitions) {
            ProjectionGenerationBarrierRegistrationId registrationId =
                    new ProjectionGenerationBarrierRegistrationId(generationId, syncState.getKafkaTopic(), partition);
            ProjectionGenerationBarrierRegistrationEntity registration =
                    new ProjectionGenerationBarrierRegistrationEntity();
            registration.setId(registrationId);
            registration.setSnapshotId(syncState.getSnapshotId());
            registration.setCutoverRequestId(request.getCutoverRequestId());
            registration.setBarrierId(null);
            registrationRepository.save(registration);
        }
        return request;
    }

    @Transactional
    public void completeCutoverRequest(
            UUID generationId,
            String snapshotId,
            String cutoverRequestId,
            String barrierId,
            String topic,
            List<Integer> partitions
    ) {
        ProjectionGenerationCutoverRequestEntity request = cutoverRequestRepository.findById(generationId)
                .orElseThrow(() -> new IllegalStateException("Cutover request was not persisted"));
        requireEquals(request.getSnapshotId(), snapshotId, "snapshotId");
        requireEquals(request.getCutoverRequestId(), cutoverRequestId, "cutoverRequestId");
        requireEquals(request.getKafkaTopic(), topic, "kafkaTopic");
        requireText(barrierId, "barrierId");

        if ("REGISTERED".equals(request.getStatus())) {
            requireEquals(request.getBarrierId(), barrierId, "barrierId");
            return;
        }

        registerBarrier(generationId, snapshotId, cutoverRequestId, barrierId, topic, partitions);
        request.setBarrierId(barrierId);
        request.setStatus("REGISTERED");
        request.setRegisteredAt(Instant.now());
        request.setLastError(null);
        cutoverRequestRepository.save(request);
    }

    @Transactional
    public void recordCutoverRequestFailure(UUID generationId, RuntimeException exception) {
        cutoverRequestRepository.findById(generationId).ifPresent(request -> {
            String message = exception.getMessage() == null
                    ? exception.getClass().getSimpleName()
                    : exception.getMessage();
            request.setLastError(message.length() <= 4000 ? message : message.substring(0, 4000));
            cutoverRequestRepository.save(request);
        });
    }

    @Transactional
    public void registerBarrier(
            UUID generationId,
            String snapshotId,
            String cutoverRequestId,
            String barrierId,
            String topic,
            List<Integer> partitions
    ) {
        requireText(snapshotId, "snapshotId");
        requireText(cutoverRequestId, "cutoverRequestId");
        requireText(barrierId, "barrierId");
        requireText(topic, "topic");
        if (partitions == null || partitions.isEmpty()) {
            throw new IllegalArgumentException("Barrier partition list must not be empty");
        }

        AccountSyncStateEntity syncState = syncStateRepository
                .findBySyncNameAndGenerationId(SYNC_NAME, generationId)
                .orElseThrow(() -> new IllegalStateException("Snapshot sync state is missing"));
        if (!snapshotId.equals(syncState.getSnapshotId())) {
            throw new IllegalArgumentException("Barrier snapshotId does not match the generation snapshot");
        }
        requireEquals(syncState.getKafkaTopic(), topic, "kafkaTopic");

        Set<Integer> expected = new HashSet<>();
        for (AccountSyncPartitionStateEntity partition : syncPartitionRepository.findAll()) {
            if (SYNC_NAME.equals(partition.getId().getSyncName())
                    && generationId.equals(partition.getId().getGenerationId())
                    && topic.equals(partition.getId().getTopic())) {
                expected.add(partition.getId().getPartitionId());
            }
        }
        Set<Integer> supplied = new HashSet<>(partitions);
        if (supplied.size() != partitions.size() || !expected.equals(supplied)) {
            throw new IllegalArgumentException("Barrier partitions must exactly match the snapshot partition set");
        }

        for (Integer partition : supplied) {
            ProjectionGenerationBarrierRegistrationId id =
                    new ProjectionGenerationBarrierRegistrationId(generationId, topic, partition);
            ProjectionGenerationBarrierRegistrationEntity existing = registrationRepository.findById(id)
                    .orElse(null);
            if (existing != null) {
                if (!snapshotId.equals(existing.getSnapshotId())
                        || !cutoverRequestId.equals(existing.getCutoverRequestId())) {
                    throw new IllegalStateException("Conflicting barrier registration already exists");
                }
                if (existing.getBarrierId() != null && !barrierId.equals(existing.getBarrierId())) {
                    throw new IllegalStateException("ABS returned a barrier ID different from the observed Kafka barrier");
                }
                existing.setBarrierId(barrierId);
                registrationRepository.save(existing);
                ProjectionGenerationPartitionBarrierEntity observed = barrierRepository.findById(id).orElse(null);
                if (observed != null && !barrierId.equals(observed.getBarrierId())) {
                    throw new IllegalStateException("Registered barrier ID conflicts with an already consumed barrier");
                }
                continue;
            }

            ProjectionGenerationBarrierRegistrationEntity registration =
                    new ProjectionGenerationBarrierRegistrationEntity();
            registration.setId(id);
            registration.setSnapshotId(snapshotId);
            registration.setCutoverRequestId(cutoverRequestId);
            registration.setBarrierId(barrierId);
            registrationRepository.save(registration);
        }
    }

    @Transactional
    public void processBarrier(UUID generationId, ConsumerRecord<String, JsonNode> record) {
        JsonNode payload = record.value();
        if (payload == null || !payload.isObject()) {
            throw new IllegalArgumentException("Cutover barrier must be a JSON object");
        }
        requireEquals(CUTOVER_BARRIER, text(payload, "eventType"), "eventType");
        requireEquals(ABS, text(payload, "sourceSystem"), "sourceSystem");

        String eventId = text(payload, "eventId");
        String snapshotId = text(payload, "snapshotId");
        String cutoverRequestId = text(payload, "cutoverRequestId");
        String barrierId = text(payload, "barrierId");
        int payloadPartition = integer(payload, "partition");

        if (payloadPartition != record.partition()) {
            throw new IllegalArgumentException("Barrier payload partition does not match Kafka record partition");
        }

        ProjectionGenerationEntity generation = generationRepository.findById(generationId)
                .orElseThrow(() -> new IllegalStateException("Projection generation does not exist"));
        if (!CATCHING_UP.equals(generation.getStatus())
                && !"READY_TO_ACTIVATE".equals(generation.getStatus())) {
            throw new IllegalStateException("Cutover barrier is not accepted for generation status "
                    + generation.getStatus());
        }

        AccountSyncStateEntity syncState = syncStateRepository
                .findBySyncNameAndGenerationId(SYNC_NAME, generationId)
                .orElseThrow(() -> new IllegalStateException("Snapshot sync state is missing"));
        if (!snapshotId.equals(syncState.getSnapshotId())) {
            throw new IllegalArgumentException("Cutover barrier snapshotId does not match generation snapshot");
        }

        ProjectionGenerationBarrierRegistrationEntity registration = registrationRepository
                .findByIdGenerationIdAndIdTopicAndIdPartitionId(
                        generationId, record.topic(), record.partition())
                .orElseThrow(() -> new IllegalStateException("Cutover barrier has not been registered for this partition"));

        requireEquals(registration.getSnapshotId(), snapshotId, "snapshotId");
        requireEquals(registration.getCutoverRequestId(), cutoverRequestId, "cutoverRequestId");
        if (registration.getBarrierId() != null) {
            requireEquals(registration.getBarrierId(), barrierId, "barrierId");
        }

        ProjectionGenerationPartitionBarrierId barrierKey =
                new ProjectionGenerationPartitionBarrierId(generationId, record.topic(), record.partition());
        ProjectionGenerationPartitionBarrierEntity existing = barrierRepository.findById(barrierKey).orElse(null);
        if (existing != null) {
            if (existing.getBarrierOffset().equals(record.offset())
                    && existing.getBarrierId().equals(barrierId)
                    && existing.getEventId().equals(eventId)) {
                return;
            }
            throw new IllegalStateException("A different cutover barrier was already recorded for this partition");
        }
        if (!CATCHING_UP.equals(generation.getStatus())) {
            throw new IllegalStateException("A new cutover barrier cannot be recorded after readiness");
        }

        ProjectionGenerationPartitionBarrierEntity acknowledgment =
                new ProjectionGenerationPartitionBarrierEntity();
        acknowledgment.setId(barrierKey);
        acknowledgment.setBarrierId(barrierId);
        acknowledgment.setBarrierOffset(record.offset());
        acknowledgment.setEventId(eventId);
        barrierRepository.save(acknowledgment);

        int updated = progressRepository.advanceProgress(
                generationId, record.topic(), record.partition(), record.offset() + 1
        );
        if (updated != 1) {
            throw new IllegalStateException("Partition progress row is missing for the cutover barrier");
        }

        log.info("Cutover barrier acknowledged: generation={}, barrierId={}, topic={}, partition={}, offset={}",
                generationId, barrierId, record.topic(), record.partition(), record.offset());
    }

    private String text(JsonNode payload, String field) {
        JsonNode value = payload.get(field);
        if (value == null || !value.isTextual() || value.asText().isBlank()) {
            throw new IllegalArgumentException("Cutover barrier field must be a non-empty string: " + field);
        }
        return value.asText();
    }

    private int integer(JsonNode payload, String field) {
        JsonNode value = payload.get(field);
        if (value == null || !value.canConvertToInt() || value.asInt() < 0) {
            throw new IllegalArgumentException("Cutover barrier field must be a non-negative integer: " + field);
        }
        return value.asInt();
    }

    private void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }

    private void requireEquals(String expected, String actual, String field) {
        if (!expected.equals(actual)) {
            throw new IllegalArgumentException("Cutover barrier " + field + " does not match registered value");
        }
    }
}
