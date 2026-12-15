package ru.arman.account.service;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.grpc.v1.AccountBalanceSyncServiceGrpc;
import ru.arman.account.grpc.v1.GetAccountSnapshotPageRequest;
import ru.arman.account.grpc.v1.GetAccountSnapshotPageResponse;
import ru.arman.account.repository.AccountSyncStateRepository;

@Service
@RequiredArgsConstructor
@Slf4j
public class AccountSnapshotPageService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String SNAPSHOT_LOADING = "SNAPSHOT_LOADING";

    private final AccountBalanceSyncServiceGrpc.AccountBalanceSyncServiceBlockingStub absStub;
    private final AccountSyncStateRepository syncStateRepository;
    private final AccountSnapshotPagePersistenceService pagePersistenceService;
    private final AccountSnapshotExpirationService expirationService;

    @Value("${app.abs.grpc.snapshot-page-size:500}")
    private int pageSize;

    public void loadAllPages(UUID generationId) {
        while (loadNextPage(generationId)) {
            // Continue until ABS returns an empty next-page token.
        }
    }

    public boolean loadNextPage(UUID generationId) {
        AccountSyncStateEntity syncState = syncStateRepository.findBySyncNameAndGenerationId(SYNC_NAME, generationId)
                .orElseThrow(() -> new IllegalStateException("Account sync state was not found for generation "
                        + generationId));

        if (!SNAPSHOT_LOADING.equals(syncState.getStatus())) {
            return false;
        }
        if (syncState.getSnapshotExpiresAt() == null || !syncState.getSnapshotExpiresAt().isAfter(Instant.now())) {
            expirationService.markExpired(generationId, syncState.getSnapshotId(),
                    "ABS snapshot token expired at " + syncState.getSnapshotExpiresAt());
            throw new IllegalStateException("ABS account snapshot token expired. Bootstrap was marked SNAPSHOT_EXPIRED; "
                    + "a staged projection rebuild is required before starting a replacement snapshot");
        }
        if (pageSize < 1 || pageSize > 5_000) {
            throw new IllegalStateException("Configured ABS snapshot page size must be between 1 and 5000");
        }

        GetAccountSnapshotPageResponse page;
        try {
            page = absStub.withDeadlineAfter(30, TimeUnit.SECONDS)
                    .getAccountSnapshotPage(GetAccountSnapshotPageRequest.newBuilder()
                            .setSnapshotToken(syncState.getSnapshotToken())
                            .setPageToken(syncState.getCursor() == null ? "" : syncState.getCursor())
                            .setPageSize(pageSize)
                            .build());
        } catch (StatusRuntimeException exception) {
            if (exception.getStatus().getCode() == Status.Code.FAILED_PRECONDITION) {
                expirationService.markExpired(generationId, syncState.getSnapshotId(),
                        "ABS rejected the snapshot token: " + exception.getStatus());
                throw new IllegalStateException("ABS rejected the snapshot token as expired or invalid. "
                        + "Bootstrap was marked SNAPSHOT_EXPIRED; a staged projection rebuild is required "
                        + "before starting a replacement snapshot", exception);
            }
            throw new IllegalStateException("Failed to load account snapshot page from ABS: "
                    + exception.getStatus(), exception);
        }

        if (!syncState.getSnapshotId().equals(page.getSnapshotId())) {
            throw new IllegalStateException("ABS returned a page belonging to a different snapshot");
        }
        if (!page.getNextPageToken().isBlank() && page.getNextPageToken().equals(syncState.getCursor())) {
            throw new IllegalStateException("ABS returned a snapshot page cursor that does not advance");
        }

        pagePersistenceService.applyPage(generationId, syncState.getSnapshotId(),
                page.getNextPageToken(), page.getItemsList());
        log.info("Applied {} account snapshot items for snapshot '{}' (generation '{}'); more pages: {}",
                page.getItemsCount(), syncState.getSnapshotId(), generationId,
                !page.getNextPageToken().isBlank());
        return !page.getNextPageToken().isBlank();
    }
}
