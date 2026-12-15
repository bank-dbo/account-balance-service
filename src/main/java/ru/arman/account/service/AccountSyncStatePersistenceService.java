package ru.arman.account.service;

import java.time.Instant;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.AccountSyncPartitionId;
import ru.arman.account.entity.AccountSyncPartitionStateEntity;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.grpc.v1.BeginAccountSnapshotResponse;
import ru.arman.account.grpc.v1.KafkaPartitionWatermark;
import ru.arman.account.repository.AccountSyncPartitionStateRepository;
import ru.arman.account.repository.AccountSyncStateRepository;

@Service
@RequiredArgsConstructor
public class AccountSyncStatePersistenceService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String SNAPSHOT_LOADING = "SNAPSHOT_LOADING";

    private final AccountSyncStateRepository syncStateRepository;
    private final AccountSyncPartitionStateRepository partitionStateRepository;

    @Transactional
    public AccountSyncStateEntity saveNewSnapshot(BeginAccountSnapshotResponse snapshot) {
        if (syncStateRepository.existsById(SYNC_NAME)) {
            return syncStateRepository.findById(SYNC_NAME).orElseThrow();
        }

        AccountSyncStateEntity syncState = new AccountSyncStateEntity();
        syncState.setSyncName(SYNC_NAME);
        syncState.setStatus(SNAPSHOT_LOADING);
        syncState.setSnapshotId(snapshot.getSnapshotId());
        syncState.setSnapshotToken(snapshot.getSnapshotToken());
        syncState.setKafkaTopic(snapshot.getKafkaTopic());
        syncState.setStartedAt(toInstant(snapshot.getCreatedAt().getSeconds(), snapshot.getCreatedAt().getNanos()));
        syncState.setSnapshotExpiresAt(
                toInstant(snapshot.getExpiresAt().getSeconds(), snapshot.getExpiresAt().getNanos()));
        syncState.setCursor("");
        syncStateRepository.saveAndFlush(syncState);

        List<AccountSyncPartitionStateEntity> partitions = snapshot.getPartitionWatermarksList().stream()
                .map(watermark -> toPartitionState(snapshot.getKafkaTopic(), watermark))
                .toList();
        partitionStateRepository.saveAll(partitions);
        return syncState;
    }

    private Instant toInstant(long seconds, int nanos) {
        return Instant.ofEpochSecond(seconds, nanos);
    }

    private AccountSyncPartitionStateEntity toPartitionState(String topic, KafkaPartitionWatermark watermark) {
        AccountSyncPartitionStateEntity state = new AccountSyncPartitionStateEntity();
        state.setId(new AccountSyncPartitionId(SYNC_NAME, topic, watermark.getPartition()));
        state.setNextOffsetExclusive(watermark.getNextOffsetExclusive());
        state.setOffsetInitialized(false);
        return state;
    }
}
