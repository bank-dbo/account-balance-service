package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Component
@RequiredArgsConstructor
@Slf4j
public class ProjectionCatchUpMonitor {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final String CATCHING_UP = "CATCHING_UP";
    private static final String READY_TO_ACTIVATE = "READY_TO_ACTIVATE";

    private final ProjectionControlRepository projectionControlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionCatchUpService catchUpService;
    private final ProjectionGenerationService generationService;
    private final ProjectionGenerationKafkaContainerManager containerManager;

    private UUID lastCaughtUpGenerationId;

    @Scheduled(fixedDelayString = "${app.kafka.catch-up-check-interval:10000}")
    public void monitor() {
        try {
            UUID buildingGenerationId = projectionControlRepository.findById(CONTROL_KEY)
                    .map(ProjectionControlEntity::getBuildingGenerationId)
                    .orElse(null);
            if (buildingGenerationId == null) {
                lastCaughtUpGenerationId = null;
                return;
            }

            var generation = generationRepository.findById(buildingGenerationId).orElse(null);
            if (generation == null) {
                lastCaughtUpGenerationId = null;
                return;
            }

            String status = generation.getStatus();
            if (!CATCHING_UP.equals(status) && !READY_TO_ACTIVATE.equals(status)) {
                lastCaughtUpGenerationId = null;
                return;
            }

            ProjectionCatchUpService.CatchUpCheckResult result = catchUpService.check(buildingGenerationId);
            if (result.caughtUpToObservedEndOffsets()) {
                if (!buildingGenerationId.equals(lastCaughtUpGenerationId)) {
                    log.info("Building projection generation '{}' caught up to observed Kafka end offsets: {}",
                            buildingGenerationId, result.lagByPartition());
                }

                // Activation stops both live consumers and performs a final durable offset comparison.
                if (CATCHING_UP.equals(status)) {
                    generationService.markReadyToActivate(buildingGenerationId);
                    log.info("Projection generation '{}' is READY_TO_ACTIVATE", buildingGenerationId);
                }
                lastCaughtUpGenerationId = buildingGenerationId;
            } else {
                if (READY_TO_ACTIVATE.equals(status)) {
                    // New live events may arrive after the generation became eligible for cutover.
                    // Return it to catch-up so a failed final cutover can be retried automatically.
                    generationService.markCatchingUp(buildingGenerationId);
                    log.info("Projection generation '{}' received new Kafka lag and returned to CATCHING_UP: {}",
                            buildingGenerationId, result.lagByPartition());
                } else if (buildingGenerationId.equals(lastCaughtUpGenerationId)) {
                    log.info("Building projection generation '{}' received new Kafka lag: {}",
                            buildingGenerationId, result.lagByPartition());
                } else {
                    log.debug("Building projection generation '{}' is catching up: {}",
                            buildingGenerationId, result.lagByPartition());
                }
                lastCaughtUpGenerationId = null;
            }
        } catch (ProjectionHistoryExpiredException exception) {
            UUID buildingGenerationId = projectionControlRepository.findById(CONTROL_KEY)
                    .map(ProjectionControlEntity::getBuildingGenerationId)
                    .orElse(null);
            if (buildingGenerationId != null) {
                log.error("Failing building projection generation '{}' because required Kafka history expired",
                        buildingGenerationId, exception);
                generationService.failGeneration(buildingGenerationId, exception.getMessage());
                containerManager.stop(buildingGenerationId);
                lastCaughtUpGenerationId = null;
            }
        } catch (IllegalStateException exception) {
            log.debug("Projection catch-up/readiness check is not available yet: {}", exception.getMessage());
        } catch (RuntimeException exception) {
            log.warn("Failed to monitor projection catch-up", exception);
        }
    }
}
