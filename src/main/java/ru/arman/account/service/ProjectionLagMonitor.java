package ru.arman.account.service;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;

@Component
@RequiredArgsConstructor
@Slf4j
public class ProjectionLagMonitor {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final String LAG_METRIC = "account.balance.kafka.consumer.lag";
    private static final String TOTAL_LAG_METRIC = "account.balance.kafka.consumer.lag.records";
    private static final String LAG_THRESHOLD_METRIC = "account.balance.kafka.consumer.lag.threshold";

    private final AdminClient adminClient;
    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionLagHealthService lagHealthService;
    private final MeterRegistry meterRegistry;
    private final AtomicLong totalLag = new AtomicLong();
    private final AtomicLong lagThreshold = new AtomicLong();
    private final ConcurrentMap<Integer, AtomicLong> partitionLag = new ConcurrentHashMap<>();

    @Value("${app.kafka.topics.account-state-updates:account-state-updates}")
    private String liveTopic;

    @Value("${app.kafka.lag.max-records:1000}")
    private long maxAllowedLag;

    @Value("${app.kafka.lag.admin-timeout:10s}")
    private java.time.Duration adminTimeout;

    @PostConstruct
    public void registerTotalLagMetric() {
        if (maxAllowedLag < 1 || adminTimeout == null || adminTimeout.isNegative()
                || adminTimeout.isZero()) {
            throw new IllegalArgumentException("Kafka lag threshold and AdminClient timeout must be positive");
        }
        lagThreshold.set(maxAllowedLag);
        Gauge.builder(TOTAL_LAG_METRIC, totalLag, AtomicLong::doubleValue)
                .description("Total unprocessed Kafka records across active account projection partitions")
                .register(meterRegistry);
        Gauge.builder(LAG_THRESHOLD_METRIC, lagThreshold, AtomicLong::doubleValue)
                .tag("topic", liveTopic)
                .description("Maximum permitted unprocessed records per active projection partition")
                .register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${app.kafka.lag.check-interval:5000}")
    public void monitorActiveProjectionLag() {
        try {
            UUID generationId = controlRepository.findById(CONTROL_KEY)
                    .map(ProjectionControlEntity::getActiveGenerationId)
                    .orElse(null);
            if (generationId == null) {
                return;
            }

            var progressRows = progressRepository.findAllByGenerationAndTopic(generationId, liveTopic);
            if (progressRows.isEmpty()) {
                return;
            }

            var descriptions = adminClient.describeTopics(Set.of(liveTopic))
                    .allTopicNames().get(adminTimeout.toMillis(), TimeUnit.MILLISECONDS);
            var description = descriptions.get(liveTopic);
            if (description == null || description.partitions().isEmpty()) {
                return;
            }

            String actualTopicId = description.topicId().toString();
            Set<Integer> actualPartitions = new HashSet<>();
            description.partitions().forEach(partition -> actualPartitions.add(partition.partition()));
            Set<Integer> persistedPartitions = new HashSet<>();
            progressRows.forEach(progress -> persistedPartitions.add(progress.getId().getPartitionId()));
            if (!actualPartitions.equals(persistedPartitions)) {
                log.debug("Skipping lag health update because Kafka partition topology differs from persisted projection: "
                        + "generation={}, persisted={}, actual={}",
                        generationId, persistedPartitions, actualPartitions);
                return;
            }

            Map<TopicPartition, OffsetSpec> endRequests = new HashMap<>();
            for (Integer partitionId : actualPartitions) {
                endRequests.put(new TopicPartition(liveTopic, partitionId), OffsetSpec.latest());
            }
            var endOffsets = adminClient.listOffsets(endRequests).all()
                    .get(adminTimeout.toMillis(), TimeUnit.MILLISECONDS);

            Map<Integer, Long> lagByPartition = new TreeMap<>();
            long observedTotalLag = 0L;
            for (var progress : progressRows) {
                int partitionId = progress.getId().getPartitionId();
                if (progress.getTopicId() == null || !actualTopicId.equals(progress.getTopicId())
                        || progress.getNextOffsetToProcess() == null) {
                    log.debug("Skipping lag health update because topic identity or durable offset is not valid: "
                            + "generation={}, partition={}", generationId, partitionId);
                    return;
                }

                TopicPartition topicPartition = new TopicPartition(liveTopic, partitionId);
                long endOffset = endOffsets.get(topicPartition).offset();
                long nextOffset = progress.getNextOffsetToProcess();
                if (nextOffset > endOffset) {
                    log.warn("Skipping lag health update because durable offset is beyond Kafka end offset: "
                                    + "generation={}, partition={}, nextOffset={}, endOffset={}",
                            generationId, partitionId, nextOffset, endOffset);
                    return;
                }

                long lag = endOffset - nextOffset;
                lagByPartition.put(partitionId, lag);
                observedTotalLag = Math.addExact(observedTotalLag, lag);
            }

            updateMetrics(lagByPartition, observedTotalLag);
            long maxPartitionLag = lagByPartition.values().stream().mapToLong(Long::longValue).max().orElse(0L);
            String details = "topic=" + liveTopic + ", partitionLag=" + lagByPartition
                    + ", totalLag=" + observedTotalLag;
            lagHealthService.updateLagHealth(generationId, maxPartitionLag, maxAllowedLag, details);

            log.debug("Active projection Kafka lag: generation={}, maxPartitionLag={}, totalLag={}, threshold={}",
                    generationId, maxPartitionLag, observedTotalLag, maxAllowedLag);
        } catch (Exception exception) {
            // A transient metadata/offset-query failure is not evidence that the projection is stale.
            log.warn("Could not calculate active projection Kafka lag; the next scheduled check will retry",
                    exception);
        }
    }

    private void updateMetrics(Map<Integer, Long> lagByPartition, long observedTotalLag) {
        totalLag.set(observedTotalLag);
        Set<Integer> activePartitions = lagByPartition.keySet();
        for (var entry : lagByPartition.entrySet()) {
            AtomicLong value = partitionLag.computeIfAbsent(entry.getKey(), partitionId -> {
                AtomicLong gaugeValue = new AtomicLong();
                Gauge.builder(LAG_METRIC, gaugeValue, AtomicLong::doubleValue)
                        .tag("topic", liveTopic)
                        .tag("partition", String.valueOf(partitionId))
                        .description("Unprocessed Kafka records in an active account projection partition")
                        .register(meterRegistry);
                return gaugeValue;
            });
            value.set(entry.getValue());
        }

        // Keep old partition gauges from reporting stale non-zero values after a topology change.
        partitionLag.forEach((partitionId, value) -> {
            if (!activePartitions.contains(partitionId)) {
                value.set(0L);
            }
        });
    }
}
