package ru.arman.account.service;

import java.time.Instant;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.repository.AccountSyncStateRepository;

@Service
@RequiredArgsConstructor
public class AccountSnapshotExpirationService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String SNAPSHOT_LOADING = "SNAPSHOT_LOADING";
    private static final String SNAPSHOT_EXPIRED = "SNAPSHOT_EXPIRED";
    private static final int MAX_ERROR_LENGTH = 2_000;

    private final AccountSyncStateRepository syncStateRepository;

    @Transactional
    public void markExpired(String snapshotId, String reason) {
        AccountSyncStateEntity syncState = syncStateRepository.findById(SYNC_NAME)
                .orElseThrow(() -> new IllegalStateException("Account sync state was not found"));

        if (!SNAPSHOT_LOADING.equals(syncState.getStatus())
                || !snapshotId.equals(syncState.getSnapshotId())) {
            throw new IllegalStateException("Cannot expire a snapshot that is not the active loading snapshot");
        }

        syncState.setStatus(SNAPSHOT_EXPIRED);
        syncState.setLastError(truncate(reason));
        syncState.setSnapshotExpiresAt(syncState.getSnapshotExpiresAt() == null
                ? Instant.now() : syncState.getSnapshotExpiresAt());
        syncStateRepository.save(syncState);
    }

    private String truncate(String value) {
        if (value == null || value.isBlank()) {
            return "ABS snapshot token expired";
        }
        return value.length() <= MAX_ERROR_LENGTH ? value : value.substring(0, MAX_ERROR_LENGTH);
    }
}
