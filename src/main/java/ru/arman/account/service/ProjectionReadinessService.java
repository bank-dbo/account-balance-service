package ru.arman.account.service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.arman.account.entity.AccountSyncPartitionStateEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionBarrierEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressEntity;
import ru.arman.account.repository.AccountSyncPartitionStateRepository;
import ru.arman.account.repository.ProjectionGenerationDltFailureRepository;
import ru.arman.account.repository.ProjectionGenerationCutoverRequestRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionBarrierRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;

@Service
@RequiredArgsConstructor
public class ProjectionReadinessService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String UNRESOLVED = "UNRESOLVED";

    private final AccountSyncPartitionStateRepository syncPartitionRepository;
    private final ProjectionGenerationPartitionBarrierRepository barrierRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionGenerationDltFailureRepository dltFailureRepository;
    private final ProjectionGenerationCutoverRequestRepository cutoverRequestRepository;

    public void assertReady(UUID generationId) {
        List<AccountSyncPartitionStateEntity> expectedPartitions = syncPartitionRepository.findAll().stream()
                .filter(row -> SYNC_NAME.equals(row.getId().getSyncName())
                        && generationId.equals(row.getId().getGenerationId()))
                .toList();
        if (expectedPartitions.isEmpty()) {
            throw new IllegalStateException("Snapshot partition watermarks are missing");
        }
        if (expectedPartitions.stream().anyMatch(row -> !row.isOffsetInitialized())) {
            throw new IllegalStateException("Not all snapshot Kafka offsets were initialized");
        }

        var cutoverRequest = cutoverRequestRepository.findById(generationId)
                .orElseThrow(() -> new IllegalStateException("Cutover barrier request is missing"));
        if (!"REGISTERED".equals(cutoverRequest.getStatus())) {
            throw new IllegalStateException("ABS cutover barrier response has not been registered yet");
        }

        List<ProjectionGenerationPartitionBarrierEntity> barriers =
                barrierRepository.findAllByIdGenerationId(generationId);
        if (barriers.size() != expectedPartitions.size()) {
            throw new IllegalStateException("Cutover barrier has not been acknowledged in every snapshot partition");
        }

        Map<String, ProjectionGenerationPartitionBarrierEntity> barrierByPartition = new HashMap<>();
        for (ProjectionGenerationPartitionBarrierEntity barrier : barriers) {
            String key = barrier.getId().getTopic() + ":" + barrier.getId().getPartitionId();
            if (barrierByPartition.put(key, barrier) != null) {
                throw new IllegalStateException("Duplicate cutover barrier acknowledgment for " + key);
            }
        }

        String barrierId = barriers.getFirst().getBarrierId();
        for (AccountSyncPartitionStateEntity expected : expectedPartitions) {
            String key = expected.getId().getTopic() + ":" + expected.getId().getPartitionId();
            ProjectionGenerationPartitionBarrierEntity barrier = barrierByPartition.get(key);
            if (barrier == null || !barrierId.equals(barrier.getBarrierId())) {
                throw new IllegalStateException("Missing or inconsistent cutover barrier acknowledgment for " + key);
            }

            ProjectionGenerationPartitionProgressEntity progress = progressRepository.findById(
                    new ru.arman.account.entity.ProjectionGenerationPartitionProgressId(
                            generationId, expected.getId().getTopic(), expected.getId().getPartitionId()
                    )
            ).orElseThrow(() -> new IllegalStateException("Partition progress is missing for " + key));

            long nextOffsetAfterBarrier = barrier.getBarrierOffset() + 1;
            if (progress.getNextOffsetToProcess() < nextOffsetAfterBarrier) {
                throw new IllegalStateException("Generation has not processed through cutover barrier for " + key);
            }
        }

        long unresolvedDltCount = dltFailureRepository.countByIdGenerationIdAndStatus(generationId, UNRESOLVED);
        if (unresolvedDltCount > 0) {
            throw new IllegalStateException("Generation has " + unresolvedDltCount + " unresolved DLT failures");
        }
    }
}
