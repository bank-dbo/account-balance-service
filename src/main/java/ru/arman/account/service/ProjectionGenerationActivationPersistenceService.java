package ru.arman.account.service;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressEntity;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;

@Service
@RequiredArgsConstructor
public class ProjectionGenerationActivationPersistenceService {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final String READY_TO_ACTIVATE = "READY_TO_ACTIVATE";
    private static final String ACTIVE = "ACTIVE";
    private static final String RETIRED = "RETIRED";
    private static final String EXPIRED = "EXPIRED";
    private static final UUID INITIAL_GENERATION_ID =
            UUID.fromString("00000000-0000-0000-0000-000000000001");

    private final PostgresLockTimeoutConfigurer lockTimeoutConfigurer;
    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionSnapshotRequestRepository snapshotRequestRepository;
    private final ProjectionReadinessService readinessService;

    @Value("${app.kafka.topics.account-state-updates}")
    private String liveUpdatesTopic;

    @Transactional
    public ActivationResult activate(UUID requestedGenerationId) {
        lockTimeoutConfigurer.apply();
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
        boolean replacingExpiredInitialSnapshot = INITIAL_GENERATION_ID.equals(previousGenerationId)
                && previous.getActivatedAt() == null
                && snapshotRequestRepository.findByGenerationId(previousGenerationId)
                        .map(request -> EXPIRED.equals(request.getStatus()))
                        .orElse(false);
        if (!replacingExpiredInitialSnapshot) {
            assertBuildingProgressIsNotBehind(previousGenerationId, buildingGenerationId);
        }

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
        List<ProjectionGenerationPartitionProgressEntity> activeProgress =
                progressRepository.findAllByGenerationAndTopic(activeGenerationId, liveUpdatesTopic);
        List<ProjectionGenerationPartitionProgressEntity> buildingProgress =
                progressRepository.findAllByGenerationAndTopic(buildingGenerationId, liveUpdatesTopic);

        Set<Integer> activePartitions = partitionIds(activeProgress);
        Set<Integer> buildingPartitions = partitionIds(buildingProgress);

        if (activePartitions.isEmpty()) {
            throw new IllegalStateException("Active generation has no live Kafka partition progress");
        }
        if (!activePartitions.equals(buildingPartitions)) {
            throw new IllegalStateException("Active and building generations have different live Kafka partition sets; "
                    + "a consistent rebuild is required before activation");
        }

        var buildingByPartition = buildingProgress.stream().collect(Collectors.toMap(
                row -> row.getId().getPartitionId(),
                ProjectionGenerationPartitionProgressEntity::getNextOffsetToProcess
        ));

        for (ProjectionGenerationPartitionProgressEntity active : activeProgress) {
            int partitionId = active.getId().getPartitionId();
            Long buildingOffset = buildingByPartition.get(partitionId);
            Long activeOffset = active.getNextOffsetToProcess();
            if (activeOffset == null || buildingOffset == null) {
                throw new IllegalStateException("Live Kafka progress is missing for partition " + partitionId);
            }
            if (buildingOffset < activeOffset) {
                throw new IllegalStateException("Building generation is behind active generation for "
                        + liveUpdatesTopic + ":" + partitionId + " (building="
                        + buildingOffset + ", active=" + activeOffset + ")");
            }
        }
    }

    private Set<Integer> partitionIds(List<ProjectionGenerationPartitionProgressEntity> progress) {
        return progress.stream()
                .map(row -> row.getId().getPartitionId())
                .collect(Collectors.toSet());
    }

    public record ActivationResult(
            UUID previousGenerationId,
            UUID activeGenerationId,
            Instant activatedAt
    ) {
    }
}
