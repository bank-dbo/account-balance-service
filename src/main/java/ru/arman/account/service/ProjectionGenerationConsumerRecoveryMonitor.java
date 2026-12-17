package ru.arman.account.service;

import java.util.Set;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.health.KafkaAvailabilityHealthIndicator;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Component
@RequiredArgsConstructor
@Slf4j
public class ProjectionGenerationConsumerRecoveryMonitor {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final Set<String> BUILDING_CONSUMER_STATUSES = Set.of(
            "SNAPSHOT_REQUESTED",
            "SNAPSHOT_LOADING",
            "SNAPSHOT_VALIDATING",
            "CATCHING_UP",
            "READY_TO_ACTIVATE"
    );

    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationKafkaContainerManager containerManager;
    private final KafkaAvailabilityHealthIndicator kafkaAvailabilityHealthIndicator;

    @Scheduled(
            initialDelayString = "${app.kafka.consumer-recovery-initial-delay:10000}",
            fixedDelayString = "${app.kafka.consumer-recovery-interval:10000}"
    )
    public void recoverProjectionConsumers() {
        if (!kafkaAvailabilityHealthIndicator.isAvailable()) {
            return;
        }
        // Use the same monitor as activation/abort so a stale control-row read
        // cannot restart the old generation after a concurrent generation switch.
        synchronized (containerManager) {
            ProjectionControlEntity control = controlRepository.findById(CONTROL_KEY).orElse(null);
            if (control == null) {
                log.warn("Projection consumer recovery skipped: control row '{}' is missing", CONTROL_KEY);
                return;
            }

            if (control.getActiveGenerationId() != null) {
                ensureRunning(control.getActiveGenerationId(), false, "active");
            }

            if (control.getBuildingGenerationId() != null) {
                var building = generationRepository.findById(control.getBuildingGenerationId()).orElse(null);
                if (building != null && BUILDING_CONSUMER_STATUSES.contains(building.getStatus())) {
                    ensureRunning(building.getGenerationId(), true, "building");
                }
            }
        }
    }

    private void ensureRunning(java.util.UUID generationId, boolean building, String role) {
        if (containerManager.isRunning(generationId)) {
            return;
        }
        try {
            log.warn("Recovering stopped {} projection Kafka consumer for generation '{}'", role, generationId);
            containerManager.start(generationId, building);
        } catch (RuntimeException exception) {
            // Keep the application alive; the next scheduled pass retries from durable DB offsets.
            log.error("Could not recover {} projection Kafka consumer for generation '{}'; retry scheduled",
                    role, generationId, exception);
        }
    }
}
