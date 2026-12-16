package ru.arman.account.service;

import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressId;
import ru.arman.account.entity.ProjectionSnapshotPartitionId;
import ru.arman.account.entity.ProjectionSnapshotRequestEntity;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.repository.ProjectionGenerationDltFailureRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.ProjectionSnapshotManifestRepository;
import ru.arman.account.repository.ProjectionSnapshotPartitionRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;

@Service
@RequiredArgsConstructor
public class SnapshotManifestValidationService {
    private final ProjectionSnapshotRequestRepository requestRepository;
    private final ProjectionSnapshotManifestRepository manifestRepository;
    private final ProjectionSnapshotPartitionRepository partitionRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationDltFailureRepository dltFailureRepository;
    private final ProjectionGenerationService generationService;

    @Scheduled(fixedDelayString = "${app.kafka.snapshot-validation-check-interval:1000}")
    @Transactional
    public void validatePendingPartitions() {
        for (var request : requestRepository.findAllByStatusIn(java.util.List.of("COMPLETED"))) {
            if (!manifestRepository.existsById(request.getRequestId())) {
                continue;
            }
            for (var partition : partitionRepository.findAllByIdRequestId(request.getRequestId())) {
                if (!"VALID".equals(partition.getValidationStatus())) {
                    validatePartition(request.getGenerationId(), request.getRequestId(),
                            partition.getId().getPartitionId());
                }
            }
        }
    }

    @Transactional
    public void validatePartition(UUID generationId, UUID requestId, int partitionId) {
        var request = requestRepository.findById(requestId).orElse(null);
        var manifest = manifestRepository.findById(requestId).orElse(null);
        if (request == null || manifest == null || !generationId.equals(request.getGenerationId())
                || !"COMPLETED".equals(request.getStatus())) {
            return;
        }
        ProjectionGenerationEntity generation = generationRepository.findById(generationId)
                .orElseThrow(() -> new IllegalStateException("Projection generation does not exist"));
        SnapshotGenerationPolicy.assertAllowed(generation, request);

        var partition = partitionRepository.findById(new ProjectionSnapshotPartitionId(requestId, partitionId))
                .orElseThrow(() -> new IllegalStateException("Snapshot partition progress is missing"));
        if (partition.getEndOffsetExclusive() == null || partition.getExpectedRecordCount() == null
                || partition.getExpectedChecksum() == null) {
            return;
        }

        var progressId = new ProjectionGenerationPartitionProgressId(
                generationId, manifest.getDataTopic(), partitionId);
        var progress = progressRepository.findById(progressId)
                .orElseThrow(() -> new IllegalStateException("Snapshot data offset progress is missing"));
        if (progress.getNextOffsetToProcess() < partition.getEndOffsetExclusive()) {
            return;
        }

        if (partition.getActualRecordCount() == null
                || !partition.getExpectedRecordCount().equals(partition.getActualRecordCount())
                || !partition.getExpectedChecksum().equalsIgnoreCase(partition.getActualChecksum())) {
            partition.setValidationStatus("INVALID");
            partitionRepository.save(partition);
            failSnapshot(request, generationId,
                    "Snapshot partition validation failed for partition " + partitionId);
            return;
        }

        if (!"VALID".equals(partition.getValidationStatus())) {
            partition.setValidationStatus("VALID");
            partition.setValidatedAt(Instant.now());
            partitionRepository.save(partition);
        }
        validateWholeManifest(request, generationId);
    }

    private void validateWholeManifest(ProjectionSnapshotRequestEntity request, UUID generationId) {
        var manifest = manifestRepository.findById(request.getRequestId()).orElseThrow();
        var partitions = partitionRepository.findAllByIdRequestId(request.getRequestId());
        if (partitions.size() != manifest.getPartitionCount()
                || partitions.stream().anyMatch(partition -> !"VALID".equals(partition.getValidationStatus()))) {
            return;
        }

        long actualTotal = partitions.stream()
                .map(partition -> partition.getActualRecordCount())
                .reduce(0L, (left, right) -> Math.addExact(left, right));
        if (actualTotal != manifest.getTotalAccounts()) {
            failSnapshot(request, generationId,
                    "Snapshot total account count does not match the manifest");
            return;
        }

        if ("SNAPSHOT_LOADING".equals(generation.getStatus())) {
            generationService.markSnapshotValidating(generationId);
            generationService.markCatchingUp(generationId);
        } else if ("ACTIVE".equals(generation.getStatus())) {
            long unresolvedDltCount = dltFailureRepository.countByIdGenerationIdAndStatus(
                    generationId, "UNRESOLVED");
            if (unresolvedDltCount == 0
                    && generation.getHealthReason() != null
                    && generation.getHealthReason().startsWith("SNAPSHOT:")) {
                generation.setHealthStatus("HEALTHY");
                generation.setHealthReason(null);
                generation.setLastError(null);
                generationRepository.save(generation);
            }
        }
    }

    private void failSnapshot(ProjectionSnapshotRequestEntity request, UUID generationId, String reason) {
        request.setStatus("FAILED");
        request.setFailureReason(reason);
        request.setUpdatedAt(Instant.now());
        requestRepository.save(request);

        ProjectionGenerationEntity generation = generationRepository.findById(generationId)
                .orElseThrow(() -> new IllegalStateException("Projection generation does not exist"));
        if ("ACTIVE".equals(generation.getStatus())) {
            if (!"DEGRADED".equals(generation.getHealthStatus())
                    || generation.getHealthReason() == null
                    || generation.getHealthReason().startsWith("SNAPSHOT:")) {
                generation.setHealthReason("SNAPSHOT: " + reason);
            }
            generation.setHealthStatus("DEGRADED");
            generation.setLastError(reason);
            generationRepository.save(generation);
        } else if (!"FAILED".equals(generation.getStatus())) {
            generationService.failGeneration(generationId, reason);
        }
    }

}
