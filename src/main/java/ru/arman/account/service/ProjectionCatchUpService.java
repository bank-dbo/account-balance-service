package ru.arman.account.service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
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

        Map<TopicPartition, OffsetSpec> offsetRequests = new HashMap<>();
        for (ProjectionGenerationPartitionProgressEntity progress : progressRows) {
            TopicPartition topicPartition = new TopicPartition(
                    liveUpdatesTopic, progress.getId().getPartitionId());
            offsetRequests.put(topicPartition, OffsetSpec.latest());
        }

        try {
            Map<TopicPartition, org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> endOffsets =
                    adminClient.listOffsets(offsetRequests).all().get(15, TimeUnit.SECONDS);

            Map<Integer, Long> lagByPartition = new HashMap<>();
            for (ProjectionGenerationPartitionProgressEntity progress : progressRows) {
                TopicPartition topicPartition = new TopicPartition(
                        liveUpdatesTopic, progress.getId().getPartitionId());
                long endOffset = endOffsets.get(topicPartition).offset();
                Long nextOffset = progress.getNextOffsetToProcess();
                if (nextOffset == null || nextOffset > endOffset) {
                    throw new IllegalStateException("Persisted projection offset is beyond Kafka end offset for "
                            + liveUpdatesTopic + ":" + topicPartition.partition()
                            + " (next=" + nextOffset + ", end=" + endOffset + ")");
                }
                lagByPartition.put(topicPartition.partition(), endOffset - nextOffset);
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
