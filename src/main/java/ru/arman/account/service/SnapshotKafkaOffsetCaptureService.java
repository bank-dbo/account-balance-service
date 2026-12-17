package ru.arman.account.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressId;
import ru.arman.account.entity.ProjectionSnapshotRequestEntity;
import ru.arman.account.entity.ProjectionSnapshotPartitionEntity;
import ru.arman.account.entity.ProjectionSnapshotPartitionId;
import ru.arman.account.repository.ProjectionSnapshotPartitionRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;

@Service
@RequiredArgsConstructor
public class SnapshotKafkaOffsetCaptureService {
    private final AdminClient adminClient;
    private final ProjectionSnapshotRequestRepository requestRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionSnapshotPartitionRepository snapshotPartitionRepository;

    @Value("${app.kafka.topics.account-state-updates:account-state-updates}")
    private String liveTopic;

    @Value("${app.kafka.topics.account-state-snapshot-data:account-state-snapshot-data}")
    private String snapshotDataTopic;

    @Value("${app.kafka.topics.account-state-snapshot-control:account-state-snapshot-control}")
    private String snapshotControlTopic;

    @Transactional
    public void capture(UUID requestId) {
        ProjectionSnapshotRequestEntity request = requestRepository.findById(requestId)
                .orElseThrow(() -> new IllegalArgumentException("Snapshot request not found: " + requestId));

        if (request.getLiveStartOffsets() != null
                && request.getSnapshotDataStartOffsets() != null
                && request.getSnapshotControlStartOffsets() != null) {
            return;
        }

        TopicOffsets liveTopicOffsets = latestTopicOffsets(liveTopic);
        Map<Integer, Long> liveOffsets = liveTopicOffsets.offsets();
        Map<Integer, Long> dataOffsets = latestOffsets(snapshotDataTopic);
        Map<Integer, Long> controlOffsets = latestOffsets(snapshotControlTopic);

        request.setLiveStartOffsets(liveOffsets);
        request.setSnapshotDataStartOffsets(dataOffsets);
        request.setSnapshotControlStartOffsets(controlOffsets);
        request.setUpdatedAt(java.time.Instant.now());
        requestRepository.save(request);

        List<ProjectionGenerationPartitionProgressEntity> progress = new ArrayList<>();
        addProgress(progress, request.getGenerationId(), liveTopic, liveOffsets, liveTopicOffsets.topicId());
        addProgress(progress, request.getGenerationId(), snapshotDataTopic, dataOffsets, null);
        addProgress(progress, request.getGenerationId(), snapshotControlTopic, controlOffsets, null);
        progressRepository.saveAll(progress);
        dataOffsets.forEach((partitionId, startOffset) -> {
            ProjectionSnapshotPartitionId id =
                    new ProjectionSnapshotPartitionId(request.getRequestId(), partitionId);
            if (!snapshotPartitionRepository.existsById(id)) {
                ProjectionSnapshotPartitionEntity partition = new ProjectionSnapshotPartitionEntity();
                partition.setId(id);
                partition.setStartOffset(startOffset);
                partition.setActualRecordCount(0L);
                partition.setActualChecksum("0".repeat(64));
                partition.setValidationStatus("PROCESSING");
                snapshotPartitionRepository.save(partition);
            }
        });
    }

    private Map<Integer, Long> latestOffsets(String topic) {
        return latestTopicOffsets(topic).offsets();
    }

    private TopicOffsets latestTopicOffsets(String topic) {
        try {
            var descriptions = adminClient.describeTopics(List.of(topic))
                    .allTopicNames().get(10, TimeUnit.SECONDS);
            var description = descriptions.get(topic);
            if (description == null || description.partitions().isEmpty()) {
                throw new IllegalStateException("Kafka topic has no partitions: " + topic);
            }

            Map<TopicPartition, OffsetSpec> requests = new LinkedHashMap<>();
            description.partitions().forEach(partition ->
                    requests.put(new TopicPartition(topic, partition.partition()), OffsetSpec.latest()));

            var offsets = adminClient.listOffsets(requests, new ListOffsetsOptions())
                    .all().get(10, TimeUnit.SECONDS);

            Map<Integer, Long> result = new LinkedHashMap<>();
            offsets.forEach((partition, offset) -> result.put(partition.partition(), offset.offset()));
            return new TopicOffsets(description.topicId().toString(), Map.copyOf(result));
        } catch (Exception exception) {
            throw new IllegalStateException("Cannot capture Kafka end offsets for topic " + topic, exception);
        }
    }

    private void addProgress(
            List<ProjectionGenerationPartitionProgressEntity> target,
            UUID generationId,
            String topic,
            Map<Integer, Long> offsets,
            String topicId
    ) {
        offsets.forEach((partition, offset) -> {
            ProjectionGenerationPartitionProgressId id =
                    new ProjectionGenerationPartitionProgressId(generationId, topic, partition);
            ProjectionGenerationPartitionProgressEntity entity = progressRepository.findById(id)
                    .orElseGet(ProjectionGenerationPartitionProgressEntity::new);
            if (entity.getId() == null) {
                entity.setId(id);
                entity.setNextOffsetToProcess(offset);
            }
            if (topicId != null) {
                if (entity.getTopicId() != null && !entity.getTopicId().equals(topicId)) {
                    throw new IllegalStateException("Kafka topic identity changed while capturing offsets for "
                            + topic + "; a fresh projection generation is required");
                }
                entity.setTopicId(topicId);
            }
            target.add(entity);
        });
    }

    private record TopicOffsets(String topicId, Map<Integer, Long> offsets) {
    }
}
