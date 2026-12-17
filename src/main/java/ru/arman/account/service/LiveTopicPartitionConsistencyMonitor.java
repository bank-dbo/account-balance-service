package ru.arman.account.service;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.UnknownTopicIdException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Component
@RequiredArgsConstructor
@Slf4j
public class LiveTopicPartitionConsistencyMonitor {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final String ACTIVE = "ACTIVE";
    private static final String HEALTHY = "HEALTHY";
    private static final String DEGRADED = "DEGRADED";
    private static final String INTEGRITY_HEALTH_REASON_PREFIX = "KAFKA_STREAM_INTEGRITY:";

    private final AdminClient adminClient;
    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;

    @Value("${app.kafka.topics.account-state-updates:account-state-updates}")
    private String liveTopic;

    @Scheduled(
            initialDelayString = "${app.kafka.partition-consistency-initial-delay:15000}",
            fixedDelayString = "${app.kafka.partition-consistency-interval:30000}"
    )
    @Transactional
    public void verifyActiveTopicPartitions() {
        ProjectionControlEntity control = controlRepository.findById(CONTROL_KEY).orElse(null);
        if (control == null || control.getActiveGenerationId() == null) {
            return;
        }

        ProjectionGenerationEntity generation = generationRepository
                .findByIdForUpdate(control.getActiveGenerationId()).orElse(null);
        if (generation == null || !ACTIVE.equals(generation.getStatus())) {
            return;
        }

        try {
            var descriptions = adminClient.describeTopics(Set.of(liveTopic))
                    .allTopicNames().get(10, TimeUnit.SECONDS);
            var description = descriptions.get(liveTopic);
            if (description == null || description.partitions().isEmpty()) {
                degrade(generation, "live Kafka topic '" + liveTopic
                        + "' is missing or has no partitions; a fresh full snapshot/rebuild is required.");
                return;
            }

            String actualTopicId = description.topicId().toString();
            Set<Integer> actualPartitions = description.partitions().stream()
                    .map(partition -> partition.partition())
                    .collect(Collectors.toSet());
            var progressRows = progressRepository
                    .findAllByGenerationAndTopic(generation.getGenerationId(), liveTopic);
            Set<Integer> persistedPartitions = progressRows.stream()
                    .map(progress -> progress.getId().getPartitionId())
                    .collect(Collectors.toSet());

            if (!actualPartitions.equals(persistedPartitions)) {
                degrade(generation, "partition set changed; persisted=" + persistedPartitions
                        + ", actual=" + actualPartitions);
                return;
            }

            Map<TopicPartition, OffsetSpec> earliestRequests = new HashMap<>();
            Map<TopicPartition, OffsetSpec> endRequests = new HashMap<>();
            for (Integer partitionId : actualPartitions) {
                TopicPartition partition = new TopicPartition(liveTopic, partitionId);
                earliestRequests.put(partition, OffsetSpec.earliest());
                endRequests.put(partition, OffsetSpec.latest());
            }
            var earliestOffsets = adminClient.listOffsets(earliestRequests).all()
                    .get(10, TimeUnit.SECONDS);
            var endOffsets = adminClient.listOffsets(endRequests).all()
                    .get(10, TimeUnit.SECONDS);

            for (var progress : progressRows) {
                int partitionId = progress.getId().getPartitionId();
                TopicPartition topicPartition = new TopicPartition(liveTopic, partitionId);
                long earliestAvailableOffset = earliestOffsets.get(topicPartition).offset();
                long endOffset = endOffsets.get(topicPartition).offset();
                Long nextOffsetToProcess = progress.getNextOffsetToProcess();

                if (progress.getTopicId() == null || !actualTopicId.equals(progress.getTopicId())) {
                    degrade(generation, "Kafka topic identity changed for partition " + partitionId
                            + "; persistedTopicId=" + progress.getTopicId()
                            + ", actualTopicId=" + actualTopicId
                            + ". A fresh full snapshot/rebuild is required.");
                    return;
                }

                if (nextOffsetToProcess == null) {
                    degrade(generation, "durable next offset is null for partition " + partitionId);
                    return;
                }
                if (nextOffsetToProcess > endOffset) {
                    degrade(generation, "durable next offset is beyond Kafka end offset for partition "
                            + partitionId + "; durableNextOffset=" + nextOffsetToProcess
                            + ", endOffset=" + endOffset
                            + ". Kafka topic may have been recreated; a fresh full snapshot/rebuild is required.");
                    return;
                }
                if (nextOffsetToProcess < earliestAvailableOffset) {
                    degrade(generation, "Kafka retention removed unprocessed history for partition "
                            + partitionId + "; durableNextOffset=" + nextOffsetToProcess
                            + ", earliestAvailableOffset=" + earliestAvailableOffset
                            + ". A fresh full snapshot/rebuild is required.");
                    return;
                }
            }
        } catch (Exception exception) {
            if (isMissingTopic(exception)) {
                degrade(generation, "live Kafka topic '" + liveTopic
                        + "' does not exist; a fresh full snapshot/rebuild is required.");
                return;
            }
            // Broker/network/authorization failures are not proof of data loss.
            log.warn("Could not verify live Kafka stream integrity for topic '{}'; will retry",
                    liveTopic, exception);
        }
    }

    private boolean isMissingTopic(Throwable exception) {
        Throwable current = exception;
        while (current != null) {
            if (current instanceof UnknownTopicOrPartitionException
                    || current instanceof UnknownTopicIdException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private void degrade(ProjectionGenerationEntity generation, String detail) {
        String reason = INTEGRITY_HEALTH_REASON_PREFIX + " " + detail;
        if (HEALTHY.equals(generation.getHealthStatus())
                || (generation.getHealthReason() != null
                && (generation.getHealthReason().startsWith(INTEGRITY_HEALTH_REASON_PREFIX)
                || generation.getHealthReason().startsWith("KAFKA_PARTITIONS:")
                || generation.getHealthReason().startsWith("KAFKA_LAG:")))) {
            generation.setHealthStatus(DEGRADED);
            generation.setHealthReason(reason);
            generationRepository.save(generation);
        }
        log.error("Active projection generation '{}' failed Kafka stream integrity check: {}",
                generation.getGenerationId(), detail);
    }
}
