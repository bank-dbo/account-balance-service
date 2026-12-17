package ru.arman.account.service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressEntity;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;

@Service
@RequiredArgsConstructor
@Slf4j
public class ProjectionCatchUpService {
    private final AdminClient adminClient;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;

    @Value("${app.kafka.topics.account-state-updates}")
    private String liveUpdatesTopic;

    public CatchUpCheckResult check(UUID generationId) {
        List<ProjectionGenerationPartitionProgressEntity> progressRows =
                progressRepository.findAllByGenerationAndTopic(generationId, liveUpdatesTopic);
        if (progressRows.isEmpty()) {
            throw new IllegalStateException("No live Kafka partition progress found for generation " + generationId);
        }

        try {
            var descriptions = adminClient.describeTopics(List.of(liveUpdatesTopic))
                    .all().get(15, TimeUnit.SECONDS);
            var description = descriptions.get(liveUpdatesTopic);
            if (description == null || description.partitions().isEmpty()) {
                throw new ProjectionHistoryExpiredException("Live Kafka topic is missing or has no partitions: "
                        + liveUpdatesTopic + ". The building generation cannot be trusted; "
                        + "a fresh full snapshot is required.");
            }

            String actualTopicId = description.topicId().toString();
            Set<Integer> actualPartitions = description.partitions().stream()
                    .map(partition -> partition.partition())
                    .collect(Collectors.toSet());
            Set<Integer> persistedPartitions = progressRows.stream()
                    .map(progress -> progress.getId().getPartitionId())
                    .collect(Collectors.toSet());
            if (!actualPartitions.equals(persistedPartitions)) {
                throw new ProjectionHistoryExpiredException("Persisted projection partitions do not match Kafka topic "
                        + liveUpdatesTopic + " (persisted=" + persistedPartitions
                        + ", actual=" + actualPartitions + "). The building generation is invalid "
                        + "and must be discarded; start a fresh full snapshot after the topic topology is stable.");
            }

            Map<TopicPartition, OffsetSpec> beginningRequests = new HashMap<>();
            Map<TopicPartition, OffsetSpec> endRequests = new HashMap<>();
            for (Integer partitionId : actualPartitions) {
                TopicPartition topicPartition = new TopicPartition(liveUpdatesTopic, partitionId);
                beginningRequests.put(topicPartition, OffsetSpec.earliest());
                endRequests.put(topicPartition, OffsetSpec.latest());
            }

            var beginningOffsets = adminClient.listOffsets(beginningRequests).all()
                    .get(15, TimeUnit.SECONDS);
            var endOffsets = adminClient.listOffsets(endRequests).all()
                    .get(15, TimeUnit.SECONDS);

            Map<Integer, Long> lagByPartition = new HashMap<>();
            for (ProjectionGenerationPartitionProgressEntity progress : progressRows) {
                int partitionId = progress.getId().getPartitionId();
                TopicPartition topicPartition = new TopicPartition(liveUpdatesTopic, partitionId);
                long beginningOffset = beginningOffsets.get(topicPartition).offset();
                long endOffset = endOffsets.get(topicPartition).offset();
                Long nextOffset = progress.getNextOffsetToProcess();

                if (progress.getTopicId() == null || !actualTopicId.equals(progress.getTopicId())) {
                    throw new ProjectionHistoryExpiredException("Kafka topic identity changed for "
                            + liveUpdatesTopic + "; persistedTopicId=" + progress.getTopicId()
                            + ", actualTopicId=" + actualTopicId
                            + ". A fresh full snapshot is required.");
                }
                if (nextOffset == null) {
                    throw new IllegalStateException("Persisted projection offset is null for "
                            + liveUpdatesTopic + ":" + partitionId);
                }
                if (nextOffset < beginningOffset) {
                    throw new ProjectionHistoryExpiredException("Kafka history required by projection generation was deleted for "
                            + liveUpdatesTopic + ":" + partitionId + " (next=" + nextOffset
                            + ", beginning=" + beginningOffset + "). A fresh snapshot is required.");
                }
                if (nextOffset > endOffset) {
                    throw new ProjectionHistoryExpiredException("Persisted projection offset is beyond Kafka end offset for "
                            + liveUpdatesTopic + ":" + partitionId
                            + " (next=" + nextOffset + ", end=" + endOffset
                            + "). The building generation is invalid and requires a fresh full snapshot.");
                }
                lagByPartition.put(partitionId, endOffset - nextOffset);
            }

            boolean caughtUp = lagByPartition.values().stream().allMatch(lag -> lag == 0L);
            log.info("Projection catch-up check: generation={}, topic={}, caughtUp={}, lagByPartition={}",
                    generationId, liveUpdatesTopic, caughtUp, lagByPartition);
            return new CatchUpCheckResult(caughtUp, Map.copyOf(lagByPartition));
        } catch (Exception exception) {
            if (exception instanceof IllegalStateException illegalStateException) {
                throw illegalStateException;
            }
            throw new IllegalStateException("Failed to inspect Kafka catch-up progress for generation "
                    + generationId, exception);
        }
    }

    public record CatchUpCheckResult(boolean caughtUpToObservedEndOffsets, Map<Integer, Long> lagByPartition) {
    }
}
