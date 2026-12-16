package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.messaging.consumer.SnapshotControlKafkaContainerManager;
import ru.arman.account.messaging.consumer.SnapshotDataKafkaContainerManager;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;

@Component
@RequiredArgsConstructor
public class InitialSnapshotRequestRunner implements ApplicationRunner {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final UUID INITIAL_GENERATION_ID =
            UUID.fromString("00000000-0000-0000-0000-000000000001");

    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionSnapshotRequestRepository requestRepository;
    private final ProjectionSnapshotRequestService requestService;
    private final ProjectionGenerationKafkaContainerManager liveContainerManager;
    private final SnapshotControlKafkaContainerManager controlContainerManager;
    private final SnapshotDataKafkaContainerManager dataContainerManager;

    @Override
    public void run(ApplicationArguments args) {
        var control = controlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control row is missing"));

        if (INITIAL_GENERATION_ID.equals(control.getActiveGenerationId())) {
            UUID requestId = requestService.requestSnapshot(INITIAL_GENERATION_ID, "INITIAL_SYNC");
            liveContainerManager.start(INITIAL_GENERATION_ID, false);
            startSnapshotConsumers(INITIAL_GENERATION_ID, requestId);
        }

        if (control.getBuildingGenerationId() != null) {
            UUID generationId = control.getBuildingGenerationId();
            var generation = generationRepository.findById(generationId)
                    .orElseThrow(() -> new IllegalStateException("Building generation does not exist"));
            var request = requestRepository.findByGenerationId(generationId).orElse(null);
            if (request != null && !"FAILED".equals(request.getStatus())
                    && !"EXPIRED".equals(request.getStatus())) {
                liveContainerManager.start(generationId, true);
                startSnapshotConsumers(generationId, request.getRequestId());
            }
        }
    }

    private void startSnapshotConsumers(UUID generationId, UUID requestId) {
        var request = requestRepository.findById(requestId)
                .orElseThrow(() -> new IllegalStateException("Snapshot request does not exist"));
        if (!"FAILED".equals(request.getStatus()) && !"EXPIRED".equals(request.getStatus())) {
            controlContainerManager.start(generationId);
            dataContainerManager.start(generationId);
        }
    }
}
