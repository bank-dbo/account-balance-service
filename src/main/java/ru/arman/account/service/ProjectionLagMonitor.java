package ru.arman.account.service;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PostConstruct;
import java.time.Duration;
import java.time.Instant;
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
import java.util.concurrent.atomic.AtomicReference;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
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
    private static final String MEASUREMENT_AVAILABLE_METRIC =
            "account.balance.kafka.consumer.lag.measurement.available";
    private static final String LAST_SUCCESS_METRIC =
            "account.balance.kafka.consumer.lag.measurement.last.success.timestamp";
    private static final String STALLED_PARTITIONS_METRIC =
            "account.balance.kafka.consumer.stalled.partitions";

    private final AdminClient adminClient;
    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionLagHealthService lagHealthService;
    private final ProjectionGenerationKafkaContainerManager containerManager;
    private final MeterRegistry meterRegistry;
    private final AtomicLong totalLag = new AtomicLong();
    private final AtomicLong lagThreshold = new AtomicLong();
    private final AtomicLong measurementAvailable = new AtomicLong();
    private final AtomicLong lastSuccessfulMeasurement = new AtomicLong();
    private final AtomicLong stalledPartitionCount = new AtomicLong();
    private final AtomicReference<UUID> measuredGenerationId = new AtomicReference<>();
    private final ConcurrentMap<Integer, AtomicLong> partitionLag = new ConcurrentHashMap<>();

    @Value("${app.kafka.topics.account-state-updates:account-state-updates}")
    private String liveTopic;

    @Value("${app.kafka.lag.max-records:1000}")
    private long maxAllowedLag;

    @Value("${app.kafka.lag.admin-timeout:10s}")
    private Duration adminTimeout;

    @Value("${app.kafka.lag.measurement-max-age:30s}")
    private Duration measurementMaxAge;

    @Value("${app.kafka.consumer.stall-timeout:30s}")
    private Duration consumerStallTimeout;

    @Value("${app.kafka.consumer.processing-timeout:4m}")
    private Duration consumerProcessingTimeout;

    @Value("${app.kafka.consumer.rebalance-grace:60s}")
    private Duration consumerRebalanceGrace;

    @PostConstruct
    public void registerMetrics() {
        if (maxAllowedLag < 1 || adminTimeout == null || adminTimeout.isNegative()
                || adminTimeout.isZero() || measurementMaxAge == null
                || measurementMaxAge.isNegative() || measurementMaxAge.isZero()
                || consumerStallTimeout == null || consumerStallTimeout.isNegative()
                || consumerStallTimeout.isZero() || consumerProcessingTimeout == null
                || consumerProcessingTimeout.isNegative() || consumerProcessingTimeout.isZero()
                || consumerRebalanceGrace == null || consumerRebalanceGrace.isNegative()
                || consumerRebalanceGrace.isZero()) {
            throw new IllegalArgumentException("Kafka lag threshold and monitor timeouts must be positive");
        }
        lagThreshold.set(maxAllowedLag);
        Gauge.builder(TOTAL_LAG_METRIC, totalLag, AtomicLong::doubleValue)
                .description("Total Kafka offset distance across active account projection partitions")
                .register(meterRegistry);
        Gauge.builder(LAG_THRESHOLD_METRIC, lagThreshold, AtomicLong::doubleValue)
                .tag("topic", liveTopic)
                .description("Maximum permitted Kafka offset distance per active projection partition")
                .register(meterRegistry);
        Gauge.builder(MEASUREMENT_AVAILABLE_METRIC, measurementAvailable, AtomicLong::doubleValue)
                .description("1 when the most recent active projection lag measurement completed successfully, otherwise 0")
                .register(meterRegistry);
        Gauge.builder(LAST_SUCCESS_METRIC, lastSuccessfulMeasurement, AtomicLong::doubleValue)
                .description("Unix timestamp in seconds of the last successful active projection lag measurement")
                .register(meterRegistry);
        Gauge.builder(STALLED_PARTITIONS_METRIC, stalledPartitionCount, AtomicLong::doubleValue)
                .description("Number of active live partitions with pending offsets and no recent durable progress")
                .register(meterRegistry);
    }

    public boolean isMeasurementFresh(UUID expectedGenerationId) {
        long lastSuccess = lastSuccessfulMeasurement.get();
        return expectedGenerationId != null && expectedGenerationId.equals(measuredGenerationId.get())
                && measurementAvailable.get() == 1L && lastSuccess != 0L
                && !Instant.now().isAfter(Instant.ofEpochSecond(lastSuccess).plus(measurementMaxAge));
    }

    public void assertMeasurementFresh(UUID expectedGenerationId) {
        if (!isMeasurementFresh(expectedGenerationId)) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "Kafka projection lag has not been measured successfully within "
                            + measurementMaxAge + "; projection freshness cannot be guaranteed");
        }
    }

    @Scheduled(fixedDelayString = "${app.kafka.lag.check-interval:5000}")
    public void monitorActiveProjectionLag() {
        UUID generationId;
        Map<Integer, Long> lagByPartition;
        long observedTotalLag;
        long maxPartitionLag;
        Set<Integer> stalledPartitions;
        boolean consumerRetrying;

        try {
            generationId = controlRepository.findById(CONTROL_KEY)
                    .map(ProjectionControlEntity::getActiveGenerationId)
                    .orElse(null);
            if (generationId == null) {
                markMeasurementUnavailable("active projection generation is not configured");
                return;
            }

            var progressRows = progressRepository.findAllByGenerationAndTopic(generationId, liveTopic);
            if (progressRows.isEmpty()) {
                markMeasurementUnavailable("no durable live-topic partition checkpoints exist");
                return;
            }

            var descriptions = adminClient.describeTopics(Set.of(liveTopic))
                    .allTopicNames().get(adminTimeout.toMillis(), TimeUnit.MILLISECONDS);
            var description = descriptions.get(liveTopic);
            if (description == null || description.partitions().isEmpty()) {
                markMeasurementUnavailable("Kafka returned no live-topic partition metadata");
                return;
            }

            String actualTopicId = description.topicId().toString();
            Set<Integer> actualPartitions = new HashSet<>();
            description.partitions().forEach(partition -> actualPartitions.add(partition.partition()));
            Set<Integer> persistedPartitions = new HashSet<>();
            progressRows.forEach(progress -> persistedPartitions.add(progress.getId().getPartitionId()));
            if (!actualPartitions.equals(persistedPartitions)) {
                markMeasurementUnavailable("Kafka partition topology differs from persisted projection checkpoints");
                log.warn("Skipping lag measurement because Kafka partition topology differs from persisted projection: "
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

            lagByPartition = new TreeMap<>();
            observedTotalLag = 0L;
            for (var progress : progressRows) {
                int partitionId = progress.getId().getPartitionId();
                if (progress.getTopicId() == null || !actualTopicId.equals(progress.getTopicId())
                        || progress.getNextOffsetToProcess() == null) {
                    markMeasurementUnavailable("Kafka topic identity or durable partition offset is invalid");
                    log.warn("Skipping lag measurement because topic identity or durable offset is invalid: "
                            + "generation={}, partition={}", generationId, partitionId);
                    return;
                }

                TopicPartition topicPartition = new TopicPartition(liveTopic, partitionId);
                var endOffsetMetadata = endOffsets.get(topicPartition);
                if (endOffsetMetadata == null) {
                    markMeasurementUnavailable("Kafka did not return an end offset for every partition");
                    return;
                }
                long endOffset = endOffsetMetadata.offset();
                long nextOffset = progress.getNextOffsetToProcess();
                if (nextOffset > endOffset) {
                    markMeasurementUnavailable("durable next offset is beyond Kafka end offset");
                    log.warn("Skipping lag measurement because durable offset is beyond Kafka end offset: "
                                    + "generation={}, partition={}, nextOffset={}, endOffset={}",
                            generationId, partitionId, nextOffset, endOffset);
                    return;
                }

                long lag = endOffset - nextOffset;
                lagByPartition.put(partitionId, lag);
                observedTotalLag = Math.addExact(observedTotalLag, lag);
            }

            if (lagByPartition.size() != actualPartitions.size()) {
                markMeasurementUnavailable("not every Kafka partition has a durable lag measurement");
                return;
            }
            maxPartitionLag = lagByPartition.values().stream().mapToLong(Long::longValue).max().orElse(0L);
            Instant now = Instant.now();
            Instant progressDeadline = now.minus(consumerStallTimeout);
            Instant processingDeadline = now.minus(consumerProcessingTimeout);
            Instant rebalanceDeadline = now.minus(consumerRebalanceGrace);
            stalledPartitions = new HashSet<>();
            consumerRetrying = false;
            for (var progress : progressRows) {
                int partitionId = progress.getId().getPartitionId();
                if (lagByPartition.get(partitionId) == 0L) {
                    continue;
                }

                var runtime = containerManager.getPartitionRuntimeState(generationId, liveTopic, partitionId);
                if (!runtime.assigned()) {
                    // A normal rebalance temporarily revokes partitions. Give Kafka the
                    // configured stall interval to assign them again before degrading reads.
                    if (runtime.unassignedAt() != null
                            && runtime.unassignedAt().isBefore(rebalanceDeadline)) {
                        stalledPartitions.add(partitionId);
                    }
                    continue;
                }

                // Spring Kafka pauses/retries a failed record according to the error
                // handler's backoff policy. That intentional retry interval is not a
                // consumer stall; DLT/health handling owns its eventual outcome.
                if (runtime.retrying()) {
                    consumerRetrying = true;
                    continue;
                }

                if (runtime.processingStartedAt() != null) {
                    // A slow but active handler is not a stalled consumer until its
                    // independent maximum processing duration has elapsed.
                    if (runtime.processingStartedAt().isBefore(processingDeadline)) {
                        stalledPartitions.add(partitionId);
                    }
                    continue;
                }

                Instant lastProgressAt = progress.getUpdatedAt();
                // Reassignment starts a fresh grace period; an old checkpoint timestamp
                // from before the rebalance must not cause an immediate false positive.
                if (runtime.lastAssignedAt() != null
                        && (lastProgressAt == null || runtime.lastAssignedAt().isAfter(lastProgressAt))) {
                    lastProgressAt = runtime.lastAssignedAt();
                }
                if (lastProgressAt == null || lastProgressAt.isBefore(progressDeadline)) {
                    stalledPartitions.add(partitionId);
                }
            }
        } catch (Exception exception) {
            markMeasurementUnavailable("Kafka metadata or offset measurement failed");
            log.warn("Could not calculate active projection Kafka lag; the next scheduled check will retry",
                    exception);
            return;
        }

        updateMetrics(lagByPartition, observedTotalLag);

        stalledPartitionCount.set(stalledPartitions.size());
        String details = "topic=" + liveTopic + ", partitionLag=" + lagByPartition
                + ", totalLag=" + observedTotalLag + ", stalledPartitions=" + stalledPartitions;
        try {
            lagHealthService.updateLagHealth(
                    generationId, maxPartitionLag, maxAllowedLag, !stalledPartitions.isEmpty(),
                    consumerRetrying, details);
            markMeasurementAvailable(generationId);
        } catch (Exception exception) {
            markMeasurementUnavailable("lag health state could not be reconciled with the latest measurement");
            // Keep the measurement unavailable until the health state has been reconciled; the next cycle retries.
            log.error("Kafka lag was measured but active projection health could not be updated: generation={}",
                    generationId, exception);
        }

        log.debug("Active projection Kafka lag: generation={}, maxPartitionLag={}, totalLag={}, threshold={}, "
                        + "stalledPartitions={}, stallTimeout={}, processingTimeout={}, rebalanceGrace={}",
                generationId, maxPartitionLag, observedTotalLag, maxAllowedLag,
                stalledPartitions, consumerStallTimeout, consumerProcessingTimeout, consumerRebalanceGrace);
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
                        .description("Kafka offset distance in an active account projection partition")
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

    private void markMeasurementAvailable(UUID generationId) {
        measuredGenerationId.set(generationId);
        lastSuccessfulMeasurement.set(Instant.now().getEpochSecond());
        measurementAvailable.set(1L);
    }

    private void markMeasurementUnavailable(String reason) {
        measurementAvailable.set(0L);
        log.debug("Active projection Kafka lag measurement is unavailable: {}", reason);
    }
}
