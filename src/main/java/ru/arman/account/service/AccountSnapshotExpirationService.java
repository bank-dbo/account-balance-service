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
    private static final String ACTIVE = "ACTIVE";
    private static final UUID INITIAL_GENERATION_ID =
            UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final String SNAPSHOT_EXPIRED = "SNAPSHOT_EXPIRED";
    private static final int MAX_ERROR_LENGTH = 2_000;

    private final AccountSyncStateRepository syncStateRepository;
    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;

    @Transactional
    public void markExpired(UUID generationId, String snapshotId, String reason) {
        ProjectionControlEntity control = controlRepository.findByControlKeyForUpdate(SYNC_NAME)
                .orElseThrow(() -> new IllegalStateException("Projection control row is not initialized"));
        boolean buildingGeneration = generationId.equals(control.getBuildingGenerationId());
        boolean incompleteInitialGeneration = generationId.equals(control.getActiveGenerationId())
                && INITIAL_GENERATION_ID.equals(generationId);
        if (!buildingGeneration && !incompleteInitialGeneration) {
            throw new IllegalStateException("Expired snapshot does not belong to the active initial or building generation");
        }

        ProjectionGenerationEntity generation = generationRepository.findByIdForUpdate(generationId)
                .orElseThrow(() -> new IllegalStateException("Projection generation was not found: " + generationId));
        AccountSyncStateEntity syncState = syncStateRepository.findBySyncNameAndGenerationId(SYNC_NAME, generationId)
                .orElseThrow(() -> new IllegalStateException("Account sync state was not found for generation "
                        + generationId));

        boolean alreadyExpired = SNAPSHOT_EXPIRED.equals(syncState.getStatus())
                && (buildingGeneration
                ? SNAPSHOT_EXPIRED.equals(generation.getStatus())
                : ACTIVE.equals(generation.getStatus()) && generation.getActivatedAt() == null);
        if (alreadyExpired) {
            return;
        }
        boolean generationCanExpire = buildingGeneration
                ? "SNAPSHOT_LOADING".equals(generation.getStatus())
                : ACTIVE.equals(generation.getStatus()) && generation.getActivatedAt() == null;
        if (!SNAPSHOT_LOADING.equals(syncState.getStatus())
                || !generationCanExpire
                || !snapshotId.equals(syncState.getSnapshotId())) {
            throw new IllegalStateException("Cannot expire a snapshot that is not the active loading snapshot");
        }

        String error = truncate(reason);
        syncState.setStatus(SNAPSHOT_EXPIRED);
        syncState.setLastError(error);
        if (buildingGeneration) {
            generation.setStatus(SNAPSHOT_EXPIRED);
            generation.setLastError(error);
            generationRepository.save(generation);
        }
        syncStateRepository.save(syncState);
    }

    private String truncate(String value) {
        if (value == null || value.isBlank()) {
            return "ABS snapshot token expired";
        }
        return value.length() <= MAX_ERROR_LENGTH ? value : value.substring(0, MAX_ERROR_LENGTH);
    }
}
