package ru.arman.account.service;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.AccountSyncPartitionId;
import ru.arman.account.entity.AccountSyncPartitionStateEntity;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.grpc.v1.BeginAccountSnapshotResponse;
import ru.arman.account.grpc.v1.KafkaPartitionWatermark;
import ru.arman.account.repository.AccountSyncPartitionStateRepository;
import ru.arman.account.repository.AccountSyncStateRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Service
@RequiredArgsConstructor
public class AccountSyncStatePersistenceService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String SNAPSHOT_LOADING = "SNAPSHOT_LOADING";

    private final AccountSyncStateRepository syncStateRepository;
    private final AccountSyncPartitionStateRepository partitionStateRepository;
    private final ProjectionGenerationRepository generationRepository;

    @Transactional
    public AccountSyncStateEntity saveNewSnapshot(BeginAccountSnapshotResponse snapshot, UUID generationId) {
        AccountSyncStateEntity.AccountSyncStateId id =
                new AccountSyncStateEntity.AccountSyncStateId(SYNC_NAME, generationId);
        if (syncStateRepository.existsById(id)) {
            return syncStateRepository.findById(id).orElseThrow();
        }

        AccountSyncStateEntity syncState = new AccountSyncStateEntity();
        syncState.setSyncName(SYNC_NAME);
        syncState.setGenerationId(generationId);
        syncState.setStatus(SNAPSHOT_LOADING);
        syncState.setSnapshotId(snapshot.getSnapshotId());
        syncState.setSnapshotToken(snapshot.getSnapshotToken());
        syncState.setKafkaTopic(snapshot.getKafkaTopic());
        syncState.setStartedAt(toInstant(snapshot.getCreatedAt().getSeconds(), snapshot.getCreatedAt().getNanos()));
        syncState.setSnapshotExpiresAt(
                toInstant(snapshot.getExpiresAt().getSeconds(), snapshot.getExpiresAt().getNanos()));
        syncState.setCursor("");
        syncStateRepository.saveAndFlush(syncState);

        ProjectionGenerationEntity generation = generationRepository.findById(generationId)
                .orElseThrow(() -> new IllegalStateException("Projection generation was not found: " + generationId));
        generation.setSnapshotId(snapshot.getSnapshotId());
        generation.setSnapshotToken(snapshot.getSnapshotToken());
        generation.setSnapshotExpiresAt(toInstant(
                snapshot.getExpiresAt().getSeconds(), snapshot.getExpiresAt().getNanos()));
        generation.setKafkaTopic(snapshot.getKafkaTopic());
        generation.setSnapshotCursor("");
        generationRepository.save(generation);

        List<AccountSyncPartitionStateEntity> partitions = snapshot.getPartitionWatermarksList().stream()
                .map(watermark -> toPartitionState(snapshot.getKafkaTopic(), generationId, watermark))
                .toList();
        partitionStateRepository.saveAll(partitions);
        return syncState;
    }

    private Instant toInstant(long seconds, int nanos) {
        return Instant.ofEpochSecond(seconds, nanos);
    }

    private AccountSyncPartitionStateEntity toPartitionState(
            String topic, UUID generationId, KafkaPartitionWatermark watermark) {
        AccountSyncPartitionStateEntity state = new AccountSyncPartitionStateEntity();
        state.setId(new AccountSyncPartitionId(SYNC_NAME, generationId, topic, watermark.getPartition()));
        state.setNextOffsetExclusive(watermark.getNextOffsetExclusive());
        state.setOffsetInitialized(false);
        return state;
    }
}
