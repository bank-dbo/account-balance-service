package ru.arman.account.service;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressEntity;
import ru.arman.account.entity.ProjectionSnapshotRequestEntity;
import ru.arman.account.repository.ProjectionGenerationDltFailureRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.ProjectionSnapshotManifestRepository;
import ru.arman.account.repository.ProjectionSnapshotPartitionRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;

@Service
@RequiredArgsConstructor
public class ProjectionReadinessService {
    private static final String COMPLETED = "COMPLETED";
    private static final String VALID = "VALID";
    private static final String UNRESOLVED = "UNRESOLVED";

    private final ProjectionSnapshotRequestRepository snapshotRequestRepository;
    private final ProjectionSnapshotManifestRepository snapshotManifestRepository;
    private final ProjectionSnapshotPartitionRepository snapshotPartitionRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionGenerationDltFailureRepository dltFailureRepository;
    private final ProjectionGenerationRepository generationRepository;

    @Value("${app.kafka.topics.account-state-updates}")
    private String liveUpdatesTopic;

    public void assertReady(UUID generationId) {
        ProjectionGenerationEntity generation = generationRepository.findById(generationId)
                .orElseThrow(() -> new IllegalStateException("Projection generation does not exist: " + generationId));
        if (!"HEALTHY".equals(generation.getHealthStatus())) {
            throw new IllegalStateException("Generation health is " + generation.getHealthStatus()
                    + "; reason: " + generation.getHealthReason());
        }

        ProjectionSnapshotRequestEntity request = snapshotRequestRepository.findByGenerationId(generationId)
                .orElseThrow(() -> new IllegalStateException("Snapshot request is missing for generation " + generationId));

        if (!COMPLETED.equals(request.getStatus())) {
            throw new IllegalStateException("Snapshot export has not completed for generation " + generationId);
        }

        var manifest = snapshotManifestRepository.findById(request.getRequestId())
                .orElseThrow(() -> new IllegalStateException("Validated snapshot manifest is missing"));

        var snapshotPartitions = snapshotPartitionRepository.findAllByIdRequestId(request.getRequestId());
        if (snapshotPartitions.size() != manifest.getPartitionCount()
                || snapshotPartitions.stream().anyMatch(partition -> !VALID.equals(partition.getValidationStatus()))) {
            throw new IllegalStateException("Snapshot manifest partitions have not all been validated");
        }

        long validatedAccountCount = snapshotPartitions.stream()
                .mapToLong(partition -> partition.getActualRecordCount() == null
                        ? 0L : partition.getActualRecordCount())
                .sum();
        if (validatedAccountCount != manifest.getTotalAccounts()) {
            throw new IllegalStateException("Validated snapshot account count does not match the manifest");
        }

        Map<Integer, Long> liveStartOffsets = request.getLiveStartOffsets();
        if (liveStartOffsets == null || liveStartOffsets.isEmpty()) {
            throw new IllegalStateException("Live topic start offsets are missing from the snapshot request");
        }

        List<ProjectionGenerationPartitionProgressEntity> liveProgress =
                progressRepository.findAllByGenerationAndTopic(generationId, liveUpdatesTopic);
        Set<Integer> expectedPartitions = liveStartOffsets.keySet();
        Set<Integer> initializedPartitions = liveProgress.stream()
                .map(progress -> progress.getId().getPartitionId())
                .collect(Collectors.toSet());

        if (!expectedPartitions.equals(initializedPartitions)) {
            throw new IllegalStateException("Live topic partition progress does not match the captured start offsets");
        }

        for (ProjectionGenerationPartitionProgressEntity progress : liveProgress) {
            long startOffset = liveStartOffsets.get(progress.getId().getPartitionId());
            if (progress.getNextOffsetToProcess() == null
                    || progress.getNextOffsetToProcess() < startOffset) {
                throw new IllegalStateException("Live topic partition has not reached its captured start offset: "
                        + progress.getId().getPartitionId());
            }
        }

        long unresolvedDltCount = dltFailureRepository.countByIdGenerationIdAndStatus(generationId, UNRESOLVED);
        if (unresolvedDltCount > 0) {
            throw new IllegalStateException("Generation has " + unresolvedDltCount + " unresolved DLT failures");
        }
    }
}
