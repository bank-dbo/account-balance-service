package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.repository.ProjectionControlRepository;

@Service
@RequiredArgsConstructor
@Slf4j
public class ProjectionGenerationActivationService {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";

    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationKafkaContainerManager containerManager;
    private final ProjectionGenerationActivationPersistenceService persistenceService;

    public synchronized ProjectionGenerationActivationPersistenceService.ActivationResult activate(UUID buildingGenerationId) {
        ProjectionControlEntity control = controlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control row is not initialized"));
        UUID activeGenerationId = control.getActiveGenerationId();
        UUID currentBuildingGenerationId = control.getBuildingGenerationId();

        if (activeGenerationId == null || !buildingGenerationId.equals(currentBuildingGenerationId)) {
            throw new IllegalStateException("Requested generation is not the current building generation");
        }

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
            restoreContainersAfterFailure(activeGenerationId, buildingGenerationId);
            throw exception;
        }
    }

    private void restoreContainersAfterFailure(UUID previousActiveId, UUID attemptedBuildingId) {
        ProjectionControlEntity current = controlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control row disappeared during activation"));
        UUID committedActiveId = current.getActiveGenerationId();
        UUID committedBuildingId = current.getBuildingGenerationId();

        if (attemptedBuildingId.equals(committedActiveId)) {
            // The database switch committed; never resume the retired generation.
            containerManager.start(committedActiveId, false);
            return;
        }

        containerManager.start(previousActiveId, false);
        if (attemptedBuildingId.equals(committedBuildingId)) {
            containerManager.start(attemptedBuildingId, true);
        }
    }
}
