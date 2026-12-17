package ru.arman.account.messaging.consumer;

import io.micrometer.observation.ObservationRegistry;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.Collection;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressId;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.service.SnapshotControlMessageHandler;

@Slf4j
@Component
public class SnapshotControlKafkaContainerManager {
    private final ConsumerFactory<Object, Object> consumerFactory;
    private final ObservationRegistry observationRegistry;
    private final DefaultErrorHandler errorHandler;
    private final SnapshotControlMessageHandler messageHandler;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final String topic;
    private final String groupPrefix;
    private final Duration assignmentTimeout;
    private final Duration stopTimeout;
    private final ConcurrentMap<UUID, ConcurrentMessageListenerContainer<Object, Object>> containers =
            new ConcurrentHashMap<>();

    public SnapshotControlKafkaContainerManager(
            ConsumerFactory<Object, Object> consumerFactory,
            ObservationRegistry observationRegistry,
            @Qualifier("snapshotControlErrorHandler") DefaultErrorHandler errorHandler,
            SnapshotControlMessageHandler messageHandler,
            ProjectionGenerationPartitionProgressRepository progressRepository,
            @Value("${app.kafka.topics.account-state-snapshot-control:account-state-snapshot-control}") String topic,
            @Value("${app.kafka.consumer.generation-group-prefix:account-balance-service}") String groupPrefix,
            @Value("${app.kafka.consumer.assignment-timeout:30s}") Duration assignmentTimeout,
            @Value("${app.kafka.consumer.stop-timeout:10s}") Duration stopTimeout
    ) {
        this.consumerFactory = consumerFactory;
        this.observationRegistry = observationRegistry;
        this.errorHandler = errorHandler;
        this.messageHandler = messageHandler;
        this.progressRepository = progressRepository;
        this.topic = topic;
        this.groupPrefix = groupPrefix;
        this.assignmentTimeout = assignmentTimeout;
        this.stopTimeout = stopTimeout;
    }

    public synchronized void start(UUID generationId) {
        if (generationId == null) {
            throw new IllegalArgumentException("Projection generation ID must not be null");
        }
        long expectedPartitions = progressRepository.countPartitions(generationId, topic);
        if (expectedPartitions <= 0) {
            throw new IllegalStateException("No persisted snapshot-control partitions for generation " + generationId);
        }
        CountDownLatch assigned = new CountDownLatch(Math.toIntExact(expectedPartitions));
        containers.compute(generationId, (id, existing) -> {
            if (existing != null && existing.isRunning()) {
                return existing;
            }
            if (existing != null) {
                stopAndWait(id, existing);
            }

            ContainerProperties properties = new ContainerProperties(topic);
            properties.setObservationRegistry(observationRegistry);
            properties.setObservationEnabled(true);
            properties.setGroupId(groupPrefix + "-snapshot-control-" + generationId);
            properties.setAckMode(ContainerProperties.AckMode.RECORD);
            properties.setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {
                @Override
                public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                    for (TopicPartition partition : partitions) {
                        var progressId = new ProjectionGenerationPartitionProgressId(
                                generationId, partition.topic(), partition.partition());
                        long nextOffset = progressRepository.findById(progressId)
                                .map(value -> value.getNextOffsetToProcess())
                                .orElseThrow(() -> new IllegalStateException(
                                        "No persisted snapshot control offset for generation " + generationId
                                                + ", partition " + partition.partition()));
                        consumer.seek(partition, nextOffset);
                        log.info("Seeking snapshot control consumer: generation={}, partition={}, offset={}",
                                generationId, partition.partition(), nextOffset);
                        assigned.countDown();
                    }
                }
            });
            properties.setMessageListener((MessageListener<Object, Object>) record -> {
                ConsumerRecord<String, JsonNode> typedRecord = new ConsumerRecord<>(
                        record.topic(), record.partition(), record.offset(),
                        (String) record.key(), (JsonNode) record.value());
                messageHandler.process(generationId, typedRecord);
            });

            ConcurrentMessageListenerContainer<Object, Object> container =
                    new ConcurrentMessageListenerContainer<>(consumerFactory, properties);
            container.setConcurrency(1);
            container.setCommonErrorHandler(errorHandler);
            container.setBeanName("snapshot-control-" + generationId);
            container.start();
            try {
                if (!assigned.await(assignmentTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
                    stopAndWait(generationId, container);
                    throw new IllegalStateException("Timed out waiting for snapshot-control partition assignment for "
                            + generationId);
                }
            } catch (InterruptedException exception) {
                stopAndWait(generationId, container);
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for snapshot-control partition assignment",
                        exception);
            }
            log.info("Started snapshot control Kafka container: generation={}, topic={}", generationId, topic);
            return container;
        });
    }

    public synchronized void stop(UUID generationId) {
        ConcurrentMessageListenerContainer<Object, Object> container = containers.remove(generationId);
        if (container != null) {
            stopAndWait(generationId, container);
        }
    }

    private void stopAndWait(
            UUID generationId,
            ConcurrentMessageListenerContainer<Object, Object> container
    ) {
        CountDownLatch stopped = new CountDownLatch(1);
        container.stop(stopped::countDown);
        try {
            if (!stopped.await(stopTimeout.toMillis(), TimeUnit.MILLISECONDS) || container.isRunning()) {
                throw new IllegalStateException("Snapshot control Kafka container did not stop for generation "
                        + generationId);
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while stopping snapshot control container", exception);
        }
    }

    @PreDestroy
    public synchronized void stopAll() {
        for (UUID generationId : containers.keySet()) {
            stop(generationId);
        }
    }
}
