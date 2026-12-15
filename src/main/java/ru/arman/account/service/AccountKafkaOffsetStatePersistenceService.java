package ru.arman.account.service;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.AccountSyncPartitionStateEntity;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressId;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.repository.AccountSyncPartitionStateRepository;
import ru.arman.account.repository.AccountSyncStateRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Service
@RequiredArgsConstructor
public class AccountKafkaOffsetStatePersistenceService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String COMPLETED = "COMPLETED";

    private final AccountSyncStateRepository syncStateRepository;
    private final AccountSyncPartitionStateRepository partitionStateRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionGenerationRepository generationRepository;

    @Transactional
    public void markOffsetsInitialized(UUID generationId) {
        List<AccountSyncPartitionStateEntity> partitions = partitionStateRepository.findAll().stream()
                .filter(partition -> SYNC_NAME.equals(partition.getId().getSyncName())
                        && generationId.equals(partition.getId().getGenerationId()))
                .toList();
        if (partitions.isEmpty()) {
            throw new IllegalStateException("No Kafka partition offsets were initialized");
        }

        partitions.forEach(partition -> {
            partition.setOffsetInitialized(true);

            ProjectionGenerationPartitionProgressId progressId = new ProjectionGenerationPartitionProgressId(
                    generationId,
                    partition.getId().getTopic(),
                    partition.getId().getPartitionId()
            );
            ProjectionGenerationPartitionProgressEntity progress = progressRepository.findById(progressId)
                    .orElseGet(() -> {
                        ProjectionGenerationPartitionProgressEntity entity =
                                new ProjectionGenerationPartitionProgressEntity();
                        entity.setId(progressId);
                        return entity;
                    });
            long snapshotNextOffset = partition.getNextOffsetExclusive();
            long currentNextOffset = progress.getNextOffsetToProcess() == null
                    ? snapshotNextOffset
                    : progress.getNextOffsetToProcess();
            progress.setNextOffsetToProcess(Math.max(currentNextOffset, snapshotNextOffset));
            progressRepository.save(progress);
        });
        partitionStateRepository.saveAll(partitions);

        AccountSyncStateEntity syncState = syncStateRepository.findBySyncNameAndGenerationId(SYNC_NAME, generationId)
                .orElseThrow(() -> new IllegalStateException("Account sync state was not found"));
        if (!"OFFSETS_INITIALIZING".equals(syncState.getStatus())) {
            throw new IllegalStateException("Account sync state is not awaiting Kafka offset initialization");
        }
        Instant completedAt = Instant.now();
        syncState.setStatus(COMPLETED);
        syncState.setCompletedAt(completedAt);
        syncStateRepository.save(syncState);

        ProjectionGenerationEntity generation = generationRepository.findById(generationId)
                .orElseThrow(() -> new IllegalStateException("Projection generation was not found: " + generationId));
        generation.setCompletedAt(completedAt);
        generationRepository.save(generation);
    }
}
