package ru.arman.account.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.ProjectionSnapshotRequestEntity;
import ru.arman.account.messaging.event.SnapshotRequestMessage;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;

@Slf4j
@Component
@RequiredArgsConstructor
public class SnapshotRequestPublisher {
    private static final String PENDING = "PENDING";
    private static final String PUBLISHED = "PUBLISHED";

    private final ProjectionSnapshotRequestRepository requestRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final SnapshotKafkaOffsetCaptureService offsetCaptureService;
    private final ru.arman.account.messaging.consumer.SnapshotControlKafkaContainerManager controlContainerManager;
    private final ru.arman.account.messaging.consumer.SnapshotDataKafkaContainerManager dataContainerManager;
    private final ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager liveContainerManager;
    private final ru.arman.account.repository.ProjectionGenerationRepository generationRepository;
    private final ru.arman.account.health.KafkaAvailabilityHealthIndicator kafkaAvailabilityHealthIndicator;

    @Value("${app.kafka.topics.account-state-snapshot-requests:account-state-snapshot-requests}")
    private String requestTopic;

    @Scheduled(fixedDelayString = "${app.kafka.snapshot-request-publish-interval:5000}")
    public void publishPendingRequests() {
        if (!kafkaAvailabilityHealthIndicator.isAvailable()) {
            return;
        }
        for (ProjectionSnapshotRequestEntity request : requestRepository.findAllByStatusOrderByRequestedAtAsc(PENDING)) {
            try {
                offsetCaptureService.capture(request.getRequestId());
                request = requestRepository.findById(request.getRequestId())
                        .orElseThrow(() -> new IllegalStateException("Snapshot request disappeared"));
                var generation = generationRepository.findById(request.getGenerationId())
                        .orElseThrow(() -> new IllegalStateException("Projection generation disappeared"));
                boolean building = !"ACTIVE".equals(generation.getStatus());
                liveContainerManager.start(request.getGenerationId(), building);
                controlContainerManager.start(request.getGenerationId());
                dataContainerManager.start(request.getGenerationId());
                SnapshotRequestMessage message = new SnapshotRequestMessage(
                        "SNAPSHOT_REQUEST",
                        1,
                        request.getRequestId(),
                        request.getScope(),
                        request.getReason(),
                        request.getLiveStartOffsets(),
                        request.getSnapshotDataStartOffsets(),
                        request.getSnapshotControlStartOffsets(),
                        request.getRequestedAt()
                );
                String payload = objectMapper.writeValueAsString(message);
                kafkaTemplate.send(requestTopic, request.getRequestId().toString(), payload)
                        .get(10, TimeUnit.SECONDS);
                ProjectionSnapshotRequestEntity latest = requestRepository.findById(request.getRequestId())
                        .orElseThrow(() -> new IllegalStateException("Snapshot request disappeared after publish"));
                if (latest.getPublishedAt() == null) {
                    latest.setPublishedAt(Instant.now());
                }
                if (PENDING.equals(latest.getStatus())) {
                    latest.setStatus(PUBLISHED);
                    latest.setFailureReason(null);
                }
                latest.setUpdatedAt(Instant.now());
                requestRepository.save(latest);
                log.info("Snapshot request published: requestId={}, generation={}, topic={}",
                        request.getRequestId(), request.getGenerationId(), requestTopic);
            } catch (Exception exception) {
                ProjectionSnapshotRequestEntity latest = requestRepository.findById(request.getRequestId())
                        .orElse(null);
                if (latest != null && PENDING.equals(latest.getStatus())) {
                    latest.setFailureReason(normalize(exception.getMessage()));
                    latest.setUpdatedAt(Instant.now());
                    requestRepository.save(latest);
                }
                log.error("Failed to publish snapshot request {}; it will be retried with the same requestId",
                        request.getRequestId(), exception);
            }
        }
    }

    private String normalize(String message) {
        if (message == null || message.isBlank()) {
            return "Snapshot request publication failed";
        }
        return message.length() <= 4000 ? message : message.substring(0, 4000);
    }
}
