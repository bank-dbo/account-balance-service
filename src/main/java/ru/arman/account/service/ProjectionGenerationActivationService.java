package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.AccountSyncStateRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Service
@RequiredArgsConstructor
@Slf4j
public class ProjectionGenerationActivationService {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";

    private final ProjectionControlRepository controlRepository;
    private final AccountSyncStateRepository syncStateRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationKafkaContainerManager containerManager;
    private final ProjectionGenerationActivationPersistenceService persistenceService;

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

        boolean previousActiveWasCompleted = containerManager.isRunning(activeGenerationId);
        try {
            // stop() waits for listener shutdown; in-flight records finish before the database comparison.
            // Kafka retains newly published records while both consumer groups are stopped.
            containerManager.stop(activeGenerationId);
            containerManager.stop(buildingGenerationId);

            ProjectionGenerationActivationPersistenceService.ActivationResult result =
                    persistenceService.activate(buildingGenerationId);

            // Recreate B as the active-role consumer. Its generation-specific group offsets are retained.
            containerManager.start(result.activeGenerationId(), false);
            log.info("Activated projection generation '{}'; previous generation '{}' retired",
                    result.activeGenerationId(), result.previousGenerationId());
            return result;
        } catch (RuntimeException exception) {
            restoreContainersAfterFailure(activeGenerationId, buildingGenerationId, previousActiveWasCompleted);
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
            return;
        }

        if (previousActiveWasCompleted) {
            containerManager.start(previousActiveId, false);
        }
        if (attemptedBuildingId.equals(committedBuildingId)) {
            containerManager.start(attemptedBuildingId, true);
        }
    }
}
