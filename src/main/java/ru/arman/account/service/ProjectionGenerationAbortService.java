package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.repository.ProjectionControlRepository;

@Service
@RequiredArgsConstructor
public class ProjectionGenerationAbortService {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";

    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationKafkaContainerManager containerManager;
    private final ProjectionGenerationService generationService;

    public void abort(UUID generationId, String reason) {
        synchronized (containerManager) {
            abortLocked(generationId, reason);
        }
    }

    private void abortLocked(UUID generationId, String reason) {
        ProjectionControlEntity control = controlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control row is not initialized"));
        UUID activeGenerationId = control.getActiveGenerationId();
        UUID buildingGenerationId = control.getBuildingGenerationId();

        if (!generationId.equals(buildingGenerationId)) {
            throw new IllegalStateException("Requested generation is not the current building generation");
        }

        try {
            containerManager.stop(generationId);
            generationService.failGeneration(generationId, reason);
        } catch (RuntimeException exception) {
            ProjectionControlEntity current = controlRepository.findById(CONTROL_KEY)
                    .orElseThrow(() -> new IllegalStateException(
                            "Projection control row disappeared while aborting generation"));
            if (generationId.equals(current.getBuildingGenerationId())) {
                if (activeGenerationId != null) {
                    containerManager.start(activeGenerationId, false);
                }
                containerManager.start(generationId, true);
            }
            throw exception;
        }
    }
}
