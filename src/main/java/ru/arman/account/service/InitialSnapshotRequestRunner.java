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
import ru.arman.account.repository.ProjectionSnapshotManifestRepository;
import ru.arman.account.repository.ProjectionSnapshotPartitionRepository;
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
    private final ProjectionSnapshotManifestRepository manifestRepository;
    private final ProjectionSnapshotPartitionRepository partitionRepository;
    private final ProjectionSnapshotRequestService requestService;
    private final ProjectionGenerationKafkaContainerManager liveContainerManager;
    private final SnapshotControlKafkaContainerManager controlContainerManager;
    private final SnapshotDataKafkaContainerManager dataContainerManager;

    @Override
    public void run(ApplicationArguments args) {
        var control = controlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control row is missing"));
        UUID activeGenerationId = control.getActiveGenerationId();
        if (activeGenerationId == null) {
            throw new IllegalStateException("Active projection generation is not configured");
        }

        // The active generation may have been promoted by a previous rebuild.
        // Always restore its live consumer from the durable projection_control pointer.
        liveContainerManager.start(activeGenerationId, false);

        if (INITIAL_GENERATION_ID.equals(activeGenerationId)) {
            UUID requestId = requestService.requestSnapshot(INITIAL_GENERATION_ID, "INITIAL_SYNC");
            startSnapshotConsumers(INITIAL_GENERATION_ID, requestId);
        }

        if (control.getBuildingGenerationId() != null) {
            UUID generationId = control.getBuildingGenerationId();
            generationRepository.findById(generationId)
                    .orElseThrow(() -> new IllegalStateException("Building generation does not exist"));
            var request = requestRepository.findByGenerationId(generationId).orElse(null);
            if (request != null) {
                startSnapshotConsumers(generationId, request.getRequestId());
                if (!"FAILED".equals(request.getStatus()) && !"EXPIRED".equals(request.getStatus())) {
                    liveContainerManager.start(generationId, true);
                }
            }
        }
    }

    private void startSnapshotConsumers(UUID generationId, UUID requestId) {
        var request = requestRepository.findById(requestId)
                .orElseThrow(() -> new IllegalStateException("Snapshot request does not exist"));
        if ("FAILED".equals(request.getStatus()) || "EXPIRED".equals(request.getStatus())
                || isSnapshotValidated(request)) {
            return;
        }
        controlContainerManager.start(generationId);
        dataContainerManager.start(generationId);
    }

    private boolean isSnapshotValidated(
            ru.arman.account.entity.ProjectionSnapshotRequestEntity request
    ) {
        if (!"COMPLETED".equals(request.getStatus())) {
            return false;
        }
        var manifest = manifestRepository.findById(request.getRequestId()).orElse(null);
        if (manifest == null) {
            return false;
        }
        var partitions = partitionRepository.findAllByIdRequestId(request.getRequestId());
        if (partitions.size() != manifest.getPartitionCount()
                || partitions.stream().anyMatch(partition -> !"VALID".equals(partition.getValidationStatus()))) {
            return false;
        }
        long validatedRecordCount = partitions.stream()
                .map(partition -> partition.getActualRecordCount())
                .reduce(0L, Math::addExact);
        return validatedRecordCount == manifest.getTotalAccounts();
    }
}
