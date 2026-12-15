package ru.arman.account.service;

import java.time.Instant;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.AccountSyncPartitionStateEntity;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.repository.AccountSyncPartitionStateRepository;
import ru.arman.account.repository.AccountSyncStateRepository;

@Service
@RequiredArgsConstructor
public class AccountKafkaOffsetStatePersistenceService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String COMPLETED = "COMPLETED";

    private final AccountSyncStateRepository syncStateRepository;
    private final AccountSyncPartitionStateRepository partitionStateRepository;

    @Transactional
    public void markOffsetsInitialized() {
        List<AccountSyncPartitionStateEntity> partitions = partitionStateRepository.findAll().stream()
                .filter(partition -> SYNC_NAME.equals(partition.getId().getSyncName()))
                .toList();
        if (partitions.isEmpty()) {
            throw new IllegalStateException("No Kafka partition offsets were initialized");
        }

        partitions.forEach(partition -> partition.setOffsetInitialized(true));
        partitionStateRepository.saveAll(partitions);

        AccountSyncStateEntity syncState = syncStateRepository.findById(SYNC_NAME)
                .orElseThrow(() -> new IllegalStateException("Account sync state was not found"));
        if (!"OFFSETS_INITIALIZING".equals(syncState.getStatus())) {
            throw new IllegalStateException("Account sync state is not awaiting Kafka offset initialization");
        }
        syncState.setStatus(COMPLETED);
        syncState.setCompletedAt(Instant.now());
        syncStateRepository.save(syncState);
    }
}
