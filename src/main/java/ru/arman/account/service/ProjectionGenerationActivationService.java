package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.messaging.consumer.SnapshotControlKafkaContainerManager;
import ru.arman.account.messaging.consumer.SnapshotDataKafkaContainerManager;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Service
@RequiredArgsConstructor
@Slf4j
public class ProjectionGenerationActivationService {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";

    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationKafkaContainerManager containerManager;
    private final SnapshotControlKafkaContainerManager snapshotControlContainerManager;
    private final SnapshotDataKafkaContainerManager snapshotDataContainerManager;
    private final ProjectionGenerationActivationPersistenceService persistenceService;
    private final ProjectionCatchUpService catchUpService;

    public ProjectionGenerationActivationPersistenceService.ActivationResult activate(UUID buildingGenerationId) {
        synchronized (containerManager) {
            return activateLocked(buildingGenerationId);
        }
    }

    private ProjectionGenerationActivationPersistenceService.ActivationResult activateLocked(UUID buildingGenerationId) {
        ProjectionControlEntity control = controlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control row is not initialized"));
        UUID activeGenerationId = control.getActiveGenerationId();
        UUID currentBuildingGenerationId = control.getBuildingGenerationId();

        if (buildingGenerationId != null && buildingGenerationId.equals(activeGenerationId)
                && currentBuildingGenerationId == null) {
            ProjectionGenerationEntity active = generationRepository.findById(activeGenerationId)
                    .orElseThrow(() -> new IllegalStateException("Active projection generation does not exist"));
            if (!"ACTIVE".equals(active.getStatus())) {
                throw new IllegalStateException("Projection control points to a generation that is not ACTIVE");
            }
            containerManager.start(activeGenerationId, false);
            return new ProjectionGenerationActivationPersistenceService.ActivationResult(
                    null, activeGenerationId, active.getActivatedAt());
        }
        if (activeGenerationId == null || buildingGenerationId == null
                || !buildingGenerationId.equals(currentBuildingGenerationId)) {
            throw new IllegalStateException("Requested generation is not the current building generation");
        }

        boolean previousActiveWasRunning = containerManager.isRunning(activeGenerationId);
        try {
            // Stop both live consumers and wait for in-flight records before the final offset comparison.
            containerManager.stop(activeGenerationId);
            containerManager.stop(buildingGenerationId);

            // The building snapshot has already been validated; its snapshot consumers are no longer needed.
            snapshotControlContainerManager.stop(buildingGenerationId);
            snapshotDataContainerManager.stop(buildingGenerationId);

            // Re-check the real Kafka topic topology and durable offsets after consumers have stopped.
            // This closes the race between the periodic catch-up monitor and the cutover operation.
            ProjectionCatchUpService.CatchUpCheckResult finalCatchUp = catchUpService.check(buildingGenerationId);
            if (!finalCatchUp.caughtUpToObservedEndOffsets()) {
                throw new IllegalStateException("Building generation is no longer caught up at cutover: "
                        + finalCatchUp.lagByPartition());
            }

            ProjectionGenerationActivationPersistenceService.ActivationResult result =
                    persistenceService.activate(buildingGenerationId);

            // The previous generation is retired, so any leftover initial-snapshot consumers are obsolete.
            snapshotControlContainerManager.stop(activeGenerationId);
            snapshotDataContainerManager.stop(activeGenerationId);

            // Recreate B as the active-role consumer. Its generation-specific group offsets are retained.
            containerManager.start(result.activeGenerationId(), false);
            log.info("Activated projection generation '{}'; previous generation '{}' retired",
                    result.activeGenerationId(), result.previousGenerationId());
            return result;
        } catch (RuntimeException exception) {
            restoreContainersAfterFailure(activeGenerationId, buildingGenerationId, previousActiveWasRunning);
            throw exception;
        }
    }

    private void restoreContainersAfterFailure(
            UUID previousActiveId,
            UUID attemptedBuildingId,
            boolean previousActiveWasRunning
    ) {
        ProjectionControlEntity current = controlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control row disappeared during activation"));
        UUID committedActiveId = current.getActiveGenerationId();
        UUID committedBuildingId = current.getBuildingGenerationId();

        if (attemptedBuildingId.equals(committedActiveId)) {
            // The database switch committed; never resume the retired generation.
            containerManager.start(committedActiveId, false);
            snapshotControlContainerManager.stop(committedActiveId);
            snapshotDataContainerManager.stop(committedActiveId);
            return;
        }

        if (previousActiveWasRunning) {
            containerManager.start(previousActiveId, false);
        }
        if (attemptedBuildingId.equals(committedBuildingId)) {
            containerManager.start(attemptedBuildingId, true);
        }
    }
}
