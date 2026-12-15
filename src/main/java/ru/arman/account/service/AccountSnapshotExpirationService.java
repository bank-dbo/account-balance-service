package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.AccountSyncStateRepository;

@Service
@RequiredArgsConstructor
public class AccountSnapshotExpirationService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String SNAPSHOT_LOADING = "SNAPSHOT_LOADING";
    private static final String SNAPSHOT_EXPIRED = "SNAPSHOT_EXPIRED";
    private static final int MAX_ERROR_LENGTH = 2_000;

    private final AccountSyncStateRepository syncStateRepository;
    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;

    @Transactional
    public void markExpired(UUID generationId, String snapshotId, String reason) {
        ProjectionControlEntity control = controlRepository.findByControlKeyForUpdate(SYNC_NAME)
                .orElseThrow(() -> new IllegalStateException("Projection control row is not initialized"));
        if (!generationId.equals(control.getBuildingGenerationId())) {
            throw new IllegalStateException("Expired snapshot does not belong to the current building generation");
        }

        ProjectionGenerationEntity generation = generationRepository.findByIdForUpdate(generationId)
                .orElseThrow(() -> new IllegalStateException("Projection generation was not found: " + generationId));
        AccountSyncStateEntity syncState = syncStateRepository.findBySyncNameAndGenerationId(SYNC_NAME, generationId)
                .orElseThrow(() -> new IllegalStateException("Account sync state was not found for generation "
                        + generationId));

        if (SNAPSHOT_EXPIRED.equals(syncState.getStatus())
                && SNAPSHOT_EXPIRED.equals(generation.getStatus())) {
            return;
        }
        if (!SNAPSHOT_LOADING.equals(syncState.getStatus())
                || !"SNAPSHOT_LOADING".equals(generation.getStatus())
                || !snapshotId.equals(syncState.getSnapshotId())) {
            throw new IllegalStateException("Cannot expire a snapshot that is not the active loading snapshot");
        }

        String error = truncate(reason);
        syncState.setStatus(SNAPSHOT_EXPIRED);
        syncState.setLastError(error);
        generation.setStatus(SNAPSHOT_EXPIRED);
        generation.setLastError(error);
        syncStateRepository.save(syncState);
        generationRepository.save(generation);
    }

    private String truncate(String value) {
        if (value == null || value.isBlank()) {
            return "ABS snapshot token expired";
        }
        return value.length() <= MAX_ERROR_LENGTH ? value : value.substring(0, MAX_ERROR_LENGTH);
    }
}
