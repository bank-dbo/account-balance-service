package ru.arman.account.service;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.AccountSyncPartitionStateEntity;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressId;
import ru.arman.account.repository.AccountSyncPartitionStateRepository;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Service
@RequiredArgsConstructor
public class ProjectionGenerationActivationPersistenceService {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String READY_TO_ACTIVATE = "READY_TO_ACTIVATE";
    private static final String ACTIVE = "ACTIVE";
    private static final String RETIRED = "RETIRED";

    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final AccountSyncPartitionStateRepository syncPartitionRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionReadinessService readinessService;

    @Transactional
    public ActivationResult activate(UUID requestedGenerationId) {
        ProjectionControlEntity control = controlRepository.findByControlKeyForUpdate(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control row is not initialized"));

        UUID previousGenerationId = control.getActiveGenerationId();
        UUID buildingGenerationId = control.getBuildingGenerationId();

        if (previousGenerationId == null || buildingGenerationId == null) {
            throw new IllegalStateException("Both active and building generations must be configured");
        }
        if (!buildingGenerationId.equals(requestedGenerationId)) {
            throw new IllegalStateException("Requested generation is not the current building generation");
        }

        ProjectionGenerationEntity previous = generationRepository.findByIdForUpdate(previousGenerationId)
                .orElseThrow(() -> new IllegalStateException("Active projection generation does not exist"));
        ProjectionGenerationEntity next = generationRepository.findByIdForUpdate(buildingGenerationId)
                .orElseThrow(() -> new IllegalStateException("Building projection generation does not exist"));

        if (!READY_TO_ACTIVATE.equals(next.getStatus())) {
            throw new IllegalStateException("Building generation is not READY_TO_ACTIVATE");
        }
        if (!ACTIVE.equals(previous.getStatus())) {
            throw new IllegalStateException("Current active generation does not have ACTIVE status");
        }

        readinessService.assertReady(buildingGenerationId);
        assertBuildingProgressIsNotBehind(previousGenerationId, buildingGenerationId);

        Instant activatedAt = Instant.now();
        previous.setStatus(RETIRED);
        previous.setRetiredAt(activatedAt);
        next.setStatus(ACTIVE);
        next.setActivatedAt(activatedAt);

        control.setActiveGenerationId(buildingGenerationId);
        control.setBuildingGenerationId(null);

        generationRepository.save(previous);
        generationRepository.save(next);
        controlRepository.save(control);

        return new ActivationResult(previousGenerationId, buildingGenerationId, activatedAt);
    }

    private void assertBuildingProgressIsNotBehind(UUID activeGenerationId, UUID buildingGenerationId) {
        List<AccountSyncPartitionStateEntity> expectedPartitions = syncPartitionRepository.findAll().stream()
                .filter(row -> SYNC_NAME.equals(row.getId().getSyncName())
                        && activeGenerationId.equals(row.getId().getGenerationId()))
                .toList();

        if (expectedPartitions.isEmpty()) {
            throw new IllegalStateException("Active generation has no initialized snapshot partition metadata");
        }

        for (AccountSyncPartitionStateEntity partition : expectedPartitions) {
            if (!partition.isOffsetInitialized()) {
                throw new IllegalStateException("Active generation has an uninitialized Kafka partition");
            }

            String topic = partition.getId().getTopic();
            int partitionId = partition.getId().getPartitionId();
            ProjectionGenerationPartitionProgressId activeId =
                    new ProjectionGenerationPartitionProgressId(activeGenerationId, topic, partitionId);
            ProjectionGenerationPartitionProgressId buildingId =
                    new ProjectionGenerationPartitionProgressId(buildingGenerationId, topic, partitionId);

            ProjectionGenerationPartitionProgressEntity activeProgress = progressRepository.findById(activeId)
                    .orElseThrow(() -> new IllegalStateException(
                            "Active generation progress is missing for " + topic + ":" + partitionId));
            ProjectionGenerationPartitionProgressEntity buildingProgress = progressRepository.findById(buildingId)
                    .orElseThrow(() -> new IllegalStateException(
                            "Building generation progress is missing for " + topic + ":" + partitionId));

            if (buildingProgress.getNextOffsetToProcess() < activeProgress.getNextOffsetToProcess()) {
                throw new IllegalStateException("Building generation is behind active generation for "
                        + topic + ":" + partitionId + " (building="
                        + buildingProgress.getNextOffsetToProcess() + ", active="
                        + activeProgress.getNextOffsetToProcess() + ")");
            }
        }
    }

    public record ActivationResult(
            UUID previousGenerationId,
            UUID activeGenerationId,
            Instant activatedAt
    ) {
    }
}
