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
import ru.arman.account.entity.AccountSyncPartitionStateEntity;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.repository.AccountSyncPartitionStateRepository;
import ru.arman.account.repository.AccountSyncStateRepository;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Service
@RequiredArgsConstructor
@Slf4j
public class ProjectionCatchUpService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String COMPLETED = "COMPLETED";
    private static final String CONTROL_KEY = "ACCOUNT_STATE";

    private final AdminClient adminClient;
    private final AccountSyncStateRepository syncStateRepository;
    private final AccountSyncPartitionStateRepository partitionStateRepository;
    private final ProjectionControlRepository projectionControlRepository;
    private final ProjectionGenerationRepository generationRepository;

    @Value("${app.kafka.consumer.building-group-id:account-balance-service-building}")
    private String buildingConsumerGroupId;

    public CatchUpCheckResult check(UUID generationId) {
        ProjectionControlEntity control = projectionControlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control record was not initialized"));
        if (!generationId.equals(control.getBuildingGenerationId())) {
            throw new IllegalStateException("Catch-up can only be checked for the current building generation");
        }

        AccountSyncStateEntity syncState = syncStateRepository.findBySyncNameAndGenerationId(SYNC_NAME, generationId)
                .orElseThrow(() -> new IllegalStateException("Sync state was not found for generation " + generationId));
        if (!COMPLETED.equals(syncState.getStatus())) {
            throw new IllegalStateException("Snapshot bootstrap is not completed for generation " + generationId);
        }

        String generationStatus = generationRepository.findById(generationId)
                .orElseThrow(() -> new IllegalStateException("Projection generation was not found: " + generationId))
                .getStatus();
        if (!"CATCHING_UP".equals(generationStatus)) {
            throw new IllegalStateException("Projection generation is not in CATCHING_UP status: " + generationStatus);
        }

        List<AccountSyncPartitionStateEntity> partitions = partitionStateRepository.findAll().stream()
                .filter(partition -> SYNC_NAME.equals(partition.getId().getSyncName())
                        && generationId.equals(partition.getId().getGenerationId()))
                .toList();
        if (partitions.isEmpty()) {
            throw new IllegalStateException("No Kafka partition watermarks found for generation " + generationId);
        }

        Map<TopicPartition, OffsetSpec> offsetRequests = new HashMap<>();
        for (AccountSyncPartitionStateEntity partition : partitions) {
            TopicPartition topicPartition = new TopicPartition(
                    partition.getId().getTopic(), partition.getId().getPartitionId());
            offsetRequests.put(topicPartition, OffsetSpec.latest());
        }

        try {
            Map<TopicPartition, org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo> endOffsets =
                    adminClient.listOffsets(offsetRequests).all().get(15, TimeUnit.SECONDS);
            Map<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata> committedOffsets =
                    adminClient.listConsumerGroupOffsets(buildingConsumerGroupId)
                            .partitionsToOffsetAndMetadata().get(15, TimeUnit.SECONDS);

            Map<Integer, Long> lagByPartition = new HashMap<>();
            for (TopicPartition topicPartition : offsetRequests.keySet()) {
                long endOffset = endOffsets.get(topicPartition).offset();
                org.apache.kafka.clients.consumer.OffsetAndMetadata committed =
                        committedOffsets.get(topicPartition);
                long committedOffset = committed == null ? 0L : committed.offset();
                long lag = Math.max(0L, endOffset - committedOffset);
                lagByPartition.put(topicPartition.partition(), lag);
            }

            boolean caughtUp = lagByPartition.values().stream().allMatch(lag -> lag == 0L);
            log.info("Projection catch-up check: generation={}, consumerGroup={}, caughtUp={}, lagByPartition={}",
                    generationId, buildingConsumerGroupId, caughtUp, lagByPartition);
            return new CatchUpCheckResult(caughtUp, Map.copyOf(lagByPartition));
        } catch (Exception exception) {
            throw new IllegalStateException("Failed to inspect Kafka catch-up progress for generation "
                    + generationId, exception);
        }
    }

    public record CatchUpCheckResult(boolean caughtUpToObservedEndOffsets, Map<Integer, Long> lagByPartition) {
    }
}
