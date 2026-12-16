package ru.arman.account.messaging.consumer;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.event.ListenerContainerIdleEvent;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;

@Component
@RequiredArgsConstructor
@Slf4j
public class ProjectionConsumerIdlePositionListener {
    private static final String LISTENER_PREFIX = "projection-generation-";

    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionGenerationKafkaContainerManager containerManager;

    @Value("${app.kafka.topics.account-state-updates:account-state-updates}")
    private String liveUpdatesTopic;

    @EventListener
    @Transactional
    public void onContainerIdle(ListenerContainerIdleEvent event) {
        String listenerId = event.getListenerId();
        if (listenerId == null || !listenerId.startsWith(LISTENER_PREFIX)) {
            return;
        }

        UUID generationId;
        try {
            generationId = UUID.fromString(listenerId.substring(LISTENER_PREFIX.length()));
        } catch (IllegalArgumentException exception) {
            log.warn("Ignoring idle event with unexpected projection listener id '{}'", listenerId);
            return;
        }

        Consumer<?, ?> consumer = event.getConsumer();
        for (TopicPartition partition : event.getTopicPartitions()) {
            if (!liveUpdatesTopic.equals(partition.topic())) {
                continue;
            }

            try {
                // A DLT replay may have committed while its after-commit cursor update
                // failed. Reconcile the in-memory guard from durable DLT state before
                // deciding whether an idle position can be checkpointed.
                containerManager.refreshDltState(generationId, partition.topic(), partition.partition());
                if (!containerManager.isSafeToCheckpoint(generationId, partition)) {
                    log.debug("Skipping idle position checkpoint while a record is retrying: generation={}, partition={}",
                            generationId, partition.partition());
                    continue;
                }

                long position = consumer.position(partition);
                int updated = progressRepository.advanceProgress(
                        generationId, partition.topic(), partition.partition(), position);
                if (updated != 1) {
                    throw new IllegalStateException("Missing persisted live Kafka progress for generation "
                            + generationId + ", partition " + partition.partition());
                }
                log.debug("Persisted idle Kafka position: generation={}, topic={}, partition={}, nextOffset={}",
                        generationId, partition.topic(), partition.partition(), position);
            } catch (RuntimeException exception) {
                log.warn("Could not persist idle Kafka position: generation={}, topic={}, partition={}",
                        generationId, partition.topic(), partition.partition(), exception);
            }
        }
    }
}
