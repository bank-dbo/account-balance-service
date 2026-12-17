package ru.arman.account.messaging.consumer;

import io.micrometer.observation.ObservationRegistry;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.Collection;
import java.util.Set;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressId;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.repository.ProjectionGenerationDltFailureRepository;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import ru.arman.account.config.ProjectionDltErrorHandlerFactory;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Component
public class ProjectionGenerationKafkaContainerManager {
    private final ConsumerFactory<Object, Object> consumerFactory;
    private final ObservationRegistry observationRegistry;
    private final ProjectionDltErrorHandlerFactory dltErrorHandlerFactory;
    private final AccountProjectionEventConsumer eventConsumer;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionGenerationDltFailureRepository dltFailureRepository;
    private final ProjectionPartitionCheckpointGuard checkpointGuard;
    private final String topic;
    private final String groupPrefix;
    private final Duration assignmentTimeout;
    private final Duration stopTimeout;
    private final ConcurrentMap<UUID, ConcurrentMessageListenerContainer<Object, Object>> containers =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, Boolean> buildingRoles = new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, Set<TopicPartition>> assignedPartitions = new ConcurrentHashMap<>();
    private final ConcurrentMap<PartitionKey, Instant> lastAssignedAt = new ConcurrentHashMap<>();
    private final ConcurrentMap<PartitionKey, Instant> unassignedAt = new ConcurrentHashMap<>();
    private final ConcurrentMap<PartitionKey, Instant> processingStartedAt = new ConcurrentHashMap<>();

    public ProjectionGenerationKafkaContainerManager(
            ConsumerFactory<Object, Object> consumerFactory,
            ObservationRegistry observationRegistry,
            ProjectionDltErrorHandlerFactory dltErrorHandlerFactory,
            AccountProjectionEventConsumer eventConsumer,
            ProjectionGenerationPartitionProgressRepository progressRepository,
            ProjectionGenerationDltFailureRepository dltFailureRepository,
            ProjectionPartitionCheckpointGuard checkpointGuard,
            @Value("${app.kafka.topics.account-state-updates:account-state-updates}") String topic,
            @Value("${app.kafka.consumer.generation-group-prefix:account-balance-service}") String groupPrefix,
            @Value("${app.kafka.consumer.assignment-timeout:30s}") Duration assignmentTimeout,
            @Value("${app.kafka.consumer.stop-timeout:10s}") Duration stopTimeout
    ) {
        this.consumerFactory = consumerFactory;
        this.observationRegistry = observationRegistry;
        this.dltErrorHandlerFactory = dltErrorHandlerFactory;
        this.eventConsumer = eventConsumer;
        this.progressRepository = progressRepository;
        this.dltFailureRepository = dltFailureRepository;
        this.checkpointGuard = checkpointGuard;
        this.topic = topic;
        this.groupPrefix = groupPrefix;
        this.assignmentTimeout = assignmentTimeout;
        this.stopTimeout = stopTimeout;
    }

    public String consumerGroupId(UUID generationId) {
        if (generationId == null) {
            throw new IllegalArgumentException("Projection generation ID must not be null");
        }
        UUID initialGenerationId = UUID.fromString("00000000-0000-0000-0000-000000000001");
        if (initialGenerationId.equals(generationId)) {
            // Preserve the original consumer group whose offsets were initialized by the first bootstrap.
            return groupPrefix;
        }
        return groupPrefix + "-" + generationId;
    }

    public synchronized void start(UUID generationId, boolean building) {
        String groupId = consumerGroupId(generationId);
        long expectedPartitions = progressRepository.countPartitions(generationId, topic);
        if (expectedPartitions <= 0) {
            throw new IllegalStateException("No persisted live-topic partitions for generation " + generationId);
        }
        CountDownLatch assigned = new CountDownLatch(Math.toIntExact(expectedPartitions));
        containers.compute(generationId, (id, existing) -> {
            if (existing != null && existing.isRunning()
                    && Boolean.valueOf(building).equals(buildingRoles.get(id))) {
                return existing;
            }
            if (existing != null) {
                stopContainerAndWait(id, existing);
                buildingRoles.remove(id);
            }

            ContainerProperties properties = new ContainerProperties(topic);
            properties.setObservationRegistry(observationRegistry);
            properties.setObservationEnabled(true);
            properties.setGroupId(groupId);
            properties.setAckMode(ContainerProperties.AckMode.RECORD);
            // Persist consumer positions after an empty poll so trailing Kafka offset gaps do not block catch-up.
            properties.setIdleEventInterval(1_000L);
            properties.setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {
                @Override
                public void onPartitionsRevokedBeforeCommit(
                        Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                    markPartitionsUnassigned(generationId, partitions);
                }

                @Override
                public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                    markPartitionsUnassigned(generationId, partitions);
                }

                @Override
                public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                    for (TopicPartition partition : partitions) {
                        var id = new ProjectionGenerationPartitionProgressId(
                                generationId, partition.topic(), partition.partition());
                        long persistedNextOffset = progressRepository.findById(id)
                                .map(progress -> progress.getNextOffsetToProcess())
                                .orElseThrow(() -> new IllegalStateException(
                                        "No persisted starting offset for generation " + generationId
                                                + ", topic " + partition.topic()
                                                + ", partition " + partition.partition()));
                        synchronized (checkpointGuard) {
                            var firstUnresolvedDlt = dltFailureRepository
                                    .findFirstByIdGenerationIdAndIdTopicAndIdPartitionIdAndStatusOrderByIdRecordOffsetAsc(
                                            generationId, partition.topic(), partition.partition(), "UNRESOLVED");
                            boolean unresolvedDlt = firstUnresolvedDlt.isPresent();
                            long nextOffset = firstUnresolvedDlt
                                    .map(failure -> Math.min(
                                            persistedNextOffset, failure.getId().getRecordOffset()))
                                    .orElse(persistedNextOffset);
                            checkpointGuard.initializeDltState(
                                    generationId, partition.topic(), partition.partition(), unresolvedDlt);
                            consumer.seek(partition, nextOffset);
                            log.info("Seeking projection consumer: generation={}, topic={}, partition={}, offset={}, persistedOffset={}, unresolvedDlt={}",
                                    generationId, partition.topic(), partition.partition(), nextOffset,
                                    persistedNextOffset, unresolvedDlt);
                        }
                        markPartitionAssigned(generationId, partition);
                        assigned.countDown();
                    }
                }
            });
            properties.setMessageListener((MessageListener<Object, Object>) record -> {
                ConsumerRecord<String, JsonNode> typedRecord = new ConsumerRecord<>(
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        (String) record.key(),
                        (JsonNode) record.value()
                );
                markProcessingStarted(generationId, record.topic(), record.partition());
                try {
                    eventConsumer.consume(generationId, building, typedRecord);
                    checkpointGuard.markProcessingSucceeded(
                            generationId, record.topic(), record.partition());
                } catch (RuntimeException exception) {
                    checkpointGuard.markProcessingFailed(
                            generationId, record.topic(), record.partition());
                    throw exception;
                } finally {
                    markProcessingFinished(generationId, record.topic(), record.partition());
                }
            });

            ConcurrentMessageListenerContainer<Object, Object> container =
                    new ConcurrentMessageListenerContainer<>(consumerFactory, properties);
            container.setConcurrency(1);
            container.setCommonErrorHandler(dltErrorHandlerFactory.create(generationId));
            container.setBeanName("projection-generation-" + generationId);
            container.start();
            try {
                if (!assigned.await(assignmentTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
                    stopContainerAndWait(generationId, container);
                    throw new IllegalStateException("Timed out waiting for live-topic partition assignment for "
                            + generationId);
                }
            } catch (InterruptedException exception) {
                stopContainerAndWait(generationId, container);
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for live-topic partition assignment",
                        exception);
            }

            buildingRoles.put(generationId, building);
            log.info("Started projection Kafka container: generation={}, group={}, building={}",
                    generationId, groupId, building);
            return container;
        });
    }

    public synchronized void stop(UUID generationId) {
        ConcurrentMessageListenerContainer<Object, Object> container = containers.get(generationId);
        if (container == null) {
            return;
        }

        stopContainerAndWait(generationId, container);
        containers.remove(generationId, container);
        buildingRoles.remove(generationId);
        checkpointGuard.clearTransientFailures(generationId);
        log.info("Stopped projection Kafka container: generation={}", generationId);
    }

    private void stopContainerAndWait(
            UUID generationId,
            ConcurrentMessageListenerContainer<Object, Object> container
    ) {
        CountDownLatch stopped = new CountDownLatch(1);
        container.stop(stopped::countDown);
        try {
            if (!stopped.await(stopTimeout.toMillis(), TimeUnit.MILLISECONDS) || container.isRunning()) {
                throw new IllegalStateException("Kafka container did not stop within " + stopTimeout
                        + " for generation " + generationId);
            }
            Set<TopicPartition> currentlyAssigned = assignedPartitions.getOrDefault(generationId, Set.of());
            markPartitionsUnassigned(generationId, currentlyAssigned);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while stopping Kafka container for generation "
                    + generationId, exception);
        }
    }

    @PreDestroy
    public synchronized void stopAll() {
        containers.keySet().forEach(this::stop);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markPartitionRecovered(UUID generationId, String topic, int partition, long resolvedOffset) {
        // Re-read durable state after replay commit instead of trusting a count
        // captured earlier in the replay transaction. A concurrent new DLT
        // incident must never be accidentally unblocked by a stale zero count.
        synchronized (checkpointGuard) {
            var firstUnresolvedDlt = dltFailureRepository
                    .findFirstByIdGenerationIdAndIdTopicAndIdPartitionIdAndStatusOrderByIdRecordOffsetAsc(
                            generationId, topic, partition, "UNRESOLVED");
            boolean unresolvedDlt = firstUnresolvedDlt.isPresent();

            long nextOffsetToProcess = Math.addExact(resolvedOffset, 1);
            if (firstUnresolvedDlt.isPresent()) {
                nextOffsetToProcess = Math.min(
                        nextOffsetToProcess,
                        firstUnresolvedDlt.get().getId().getRecordOffset());
            }
            int updated = progressRepository.advanceProgress(
                    generationId, topic, partition, nextOffsetToProcess);
            if (updated != 1) {
                throw new IllegalStateException("Kafka partition progress was not initialized for generation "
                        + generationId + ", topic " + topic + ", partition " + partition);
            }

            // Update the in-memory guard only after the durable cursor update succeeds.
            checkpointGuard.setDltUnresolved(generationId, topic, partition, unresolvedDlt);
        }
    }

    public void refreshDltState(UUID generationId, String topic, int partition) {
        var unresolved = dltFailureRepository
                .findFirstByIdGenerationIdAndIdTopicAndIdPartitionIdAndStatusOrderByIdRecordOffsetAsc(
                        generationId, topic, partition, "UNRESOLVED")
                .isPresent();
        checkpointGuard.setDltUnresolved(generationId, topic, partition, unresolved);
    }

    public boolean isSafeToCheckpoint(UUID generationId, TopicPartition partition) {
        return checkpointGuard.isSafeToCheckpoint(
                generationId, partition.topic(), partition.partition());
    }

    public synchronized boolean isRunning(UUID generationId) {
        ConcurrentMessageListenerContainer<Object, Object> container = containers.get(generationId);
        return container != null && container.isRunning();
    }

    public PartitionRuntimeState getPartitionRuntimeState(UUID generationId, String topic, int partition) {
        PartitionKey key = new PartitionKey(generationId, topic, partition);
        Set<TopicPartition> assigned = assignedPartitions.get(generationId);
        TopicPartition topicPartition = new TopicPartition(topic, partition);
        return new PartitionRuntimeState(
                assigned != null && assigned.contains(topicPartition),
                lastAssignedAt.get(key),
                unassignedAt.get(key),
                processingStartedAt.get(key),
                checkpointGuard.isProcessingFailed(generationId, topic, partition)
        );
    }

    private void markPartitionAssigned(UUID generationId, TopicPartition partition) {
        PartitionKey key = new PartitionKey(generationId, partition.topic(), partition.partition());
        assignedPartitions.computeIfAbsent(generationId, ignored -> ConcurrentHashMap.newKeySet())
                .add(partition);
        lastAssignedAt.put(key, Instant.now());
        unassignedAt.remove(key);
    }

    private void markPartitionsUnassigned(UUID generationId, Collection<TopicPartition> partitions) {
        Set<TopicPartition> assigned = assignedPartitions.computeIfAbsent(
                generationId, ignored -> ConcurrentHashMap.newKeySet());
        Instant now = Instant.now();
        for (TopicPartition partition : partitions) {
            assigned.remove(partition);
            PartitionKey key = new PartitionKey(generationId, partition.topic(), partition.partition());
            unassignedAt.put(key, now);
            processingStartedAt.remove(key);
        }
    }

    private void markProcessingStarted(UUID generationId, String topic, int partition) {
        processingStartedAt.put(new PartitionKey(generationId, topic, partition), Instant.now());
    }

    private void markProcessingFinished(UUID generationId, String topic, int partition) {
        processingStartedAt.remove(new PartitionKey(generationId, topic, partition));
    }

    private record PartitionKey(UUID generationId, String topic, int partition) {
    }

    public record PartitionRuntimeState(
            boolean assigned,
            Instant lastAssignedAt,
            Instant unassignedAt,
            Instant processingStartedAt,
            boolean retrying
    ) {
    }
}
