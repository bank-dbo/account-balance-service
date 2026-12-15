package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.repository.ProjectionControlRepository;

@Component
@RequiredArgsConstructor
@Slf4j
public class ProjectionCatchUpMonitor {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";

    private final ProjectionControlRepository projectionControlRepository;
    private final ProjectionCatchUpService catchUpService;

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

            ProjectionCatchUpService.CatchUpCheckResult result = catchUpService.check(buildingGenerationId);
            if (result.caughtUpToObservedEndOffsets()) {
                if (!buildingGenerationId.equals(lastCaughtUpGenerationId)) {
                    log.info("Building projection generation '{}' caught up to Kafka end offsets observed "
                            + "during the latest check. This is not yet a cutover barrier.",
                            buildingGenerationId);
                }
                lastCaughtUpGenerationId = buildingGenerationId;
            } else {
                if (buildingGenerationId.equals(lastCaughtUpGenerationId)) {
                    log.info("Building projection generation '{}' received new Kafka lag: {}",
                            buildingGenerationId, result.lagByPartition());
                } else {
                    log.debug("Building projection generation '{}' is catching up: {}",
                            buildingGenerationId, result.lagByPartition());
                }
                lastCaughtUpGenerationId = null;
            }
        } catch (IllegalStateException exception) {
            log.debug("Projection catch-up check is not available yet: {}", exception.getMessage());
        } catch (RuntimeException exception) {
            log.warn("Failed to monitor projection catch-up", exception);
        }
    }
}
