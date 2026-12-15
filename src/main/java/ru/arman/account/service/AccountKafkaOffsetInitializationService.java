package ru.arman.account.service;

import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupState;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.AccountSyncPartitionStateEntity;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.repository.AccountSyncPartitionStateRepository;
import ru.arman.account.repository.AccountSyncStateRepository;

@Service
@RequiredArgsConstructor
@Slf4j
public class AccountKafkaOffsetInitializationService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String OFFSETS_INITIALIZING = "OFFSETS_INITIALIZING";
    private static final String COMPLETED = "COMPLETED";

    private final AdminClient adminClient;
    private final AccountSyncStateRepository syncStateRepository;
    private final AccountSyncPartitionStateRepository partitionStateRepository;

    @Value("${spring.kafka.consumer.group-id}")
    private String consumerGroupId;

    public void initializeOffsets() {
        AccountSyncStateEntity syncState = syncStateRepository.findById(SYNC_NAME)
                .orElseThrow(() -> new IllegalStateException("Account sync state was not found"));

        if (COMPLETED.equals(syncState.getStatus())) {
            return;
        }
        if (!OFFSETS_INITIALIZING.equals(syncState.getStatus())) {
            throw new IllegalStateException("Account snapshot pages have not been fully loaded");
        }

        List<AccountSyncPartitionStateEntity> partitions = partitionStateRepository.findAll().stream()
                .filter(state -> SYNC_NAME.equals(state.getId().getSyncName()))
                .toList();
        if (partitions.isEmpty()) {
            throw new IllegalStateException("No Kafka partition watermarks were persisted for the snapshot");
        }

        verifyConsumerGroupIsInactive();
        verifyTopicPartitions(syncState.getKafkaTopic(), partitions);

        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (AccountSyncPartitionStateEntity partition : partitions) {
            offsets.put(
                    new TopicPartition(partition.getId().getTopic(), partition.getId().getPartitionId()),
                    new OffsetAndMetadata(partition.getNextOffsetExclusive())
            );
        }

        try {
            adminClient.alterConsumerGroupOffsets(consumerGroupId, offsets)
                    .all()
                    .get(30, TimeUnit.SECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException("Failed to initialize Kafka offsets for consumer group '"
                    + consumerGroupId + "'", exception);
        }

        markOffsetsInitialized();
        log.info("Initialized {} Kafka partition offsets for consumer group '{}'",
                offsets.size(), consumerGroupId);
    }

    private void verifyConsumerGroupIsInactive() {
        try {
            ConsumerGroupDescription description = adminClient.describeConsumerGroups(List.of(consumerGroupId))
                    .describedGroups().get(consumerGroupId).get(15, TimeUnit.SECONDS);
            ConsumerGroupState state = description.state();
            if (state != ConsumerGroupState.EMPTY && state != ConsumerGroupState.DEAD) {
                throw new IllegalStateException("Kafka consumer group '" + consumerGroupId
                        + "' must be inactive before changing offsets; current state: " + state);
            }
            if (!description.members().isEmpty()) {
                throw new IllegalStateException("Kafka consumer group '" + consumerGroupId
                        + "' still has active members");
            }
        } catch (IllegalStateException exception) {
            throw exception;
        } catch (Exception exception) {
            throw new IllegalStateException("Unable to verify that Kafka consumer group '"
                    + consumerGroupId + "' is inactive", exception);
        }
    }

    private void verifyTopicPartitions(String topic, List<AccountSyncPartitionStateEntity> watermarks) {
        try {
            Set<Integer> actualPartitions = adminClient.describeTopics(List.of(topic))
                    .allTopicNames().get(15, TimeUnit.SECONDS)
                    .get(topic).partitions().stream()
                    .map(partition -> partition.partition())
                    .collect(Collectors.toSet());
            Set<Integer> watermarkPartitions = watermarks.stream()
                    .map(partition -> partition.getId().getPartitionId())
                    .collect(Collectors.toSet());

            if (!actualPartitions.equals(watermarkPartitions)) {
                throw new IllegalStateException("ABS snapshot watermarks do not match Kafka topic partitions. "
                        + "Topic partitions: " + actualPartitions + ", snapshot watermarks: " + watermarkPartitions);
            }
        } catch (IllegalStateException exception) {
            throw exception;
        } catch (Exception exception) {
            throw new IllegalStateException("Unable to verify Kafka partitions for topic '" + topic + "'", exception);
        }
    }

    @Transactional
    protected void markOffsetsInitialized() {
        List<AccountSyncPartitionStateEntity> partitions = partitionStateRepository.findAll().stream()
                .filter(state -> SYNC_NAME.equals(state.getId().getSyncName()))
                .toList();
        partitions.forEach(partition -> partition.setOffsetInitialized(true));
        partitionStateRepository.saveAll(partitions);

        AccountSyncStateEntity syncState = syncStateRepository.findById(SYNC_NAME)
                .orElseThrow(() -> new IllegalStateException("Account sync state was not found"));
        if (partitions.stream().anyMatch(partition -> !partition.isOffsetInitialized())) {
            throw new IllegalStateException("Not all Kafka partition offsets were initialized");
        }
        syncState.setStatus(COMPLETED);
        syncState.setCompletedAt(Instant.now());
        syncStateRepository.save(syncState);
    }
}
