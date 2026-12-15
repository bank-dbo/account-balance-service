package ru.arman.account.service;

import com.google.protobuf.Timestamp;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.grpc.v1.AccountSnapshot;
import ru.arman.account.grpc.v1.AccountSnapshotItem;
import ru.arman.account.grpc.v1.BalanceSnapshot;
import ru.arman.account.messaging.event.AccountBalanceSnapshotEvent;
import ru.arman.account.messaging.event.AccountSnapshotEvent;
import ru.arman.account.repository.AccountSyncStateRepository;
import ru.arman.account.repository.ProjectionControlRepository;

@Service
@RequiredArgsConstructor
public class AccountSnapshotPagePersistenceService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final String SNAPSHOT_LOADING = "SNAPSHOT_LOADING";
    private static final String OFFSETS_INITIALIZING = "OFFSETS_INITIALIZING";
    private static final String ABS_SOURCE_SYSTEM = "ABS";

    private final AccountSyncStateRepository syncStateRepository;
    private final ProjectionControlRepository projectionControlRepository;
    private final AccountProjectionService projectionService;

    @Transactional
    public void applyPage(String snapshotId, String nextPageToken, List<AccountSnapshotItem> items) {
        AccountSyncStateEntity syncState = syncStateRepository.findById(SYNC_NAME)
                .orElseThrow(() -> new IllegalStateException("Account sync state was not found"));

        if (!SNAPSHOT_LOADING.equals(syncState.getStatus()) || !snapshotId.equals(syncState.getSnapshotId())) {
            throw new IllegalStateException("Snapshot page does not match the active bootstrap");
        }

        UUID generationId = resolveSnapshotGenerationId();

        for (AccountSnapshotItem item : items) {
            applyItem(snapshotId, generationId, item);
        }

        if (nextPageToken.isBlank()) {
            syncState.setCursor("");
            syncState.setStatus(OFFSETS_INITIALIZING);
        } else {
            syncState.setCursor(nextPageToken);
        }
        syncStateRepository.save(syncState);
    }

    private UUID resolveSnapshotGenerationId() {
        ProjectionControlEntity control = projectionControlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control record was not initialized"));

        UUID generationId = control.getBuildingGenerationId() != null
                ? control.getBuildingGenerationId()
                : control.getActiveGenerationId();

        if (generationId == null) {
            throw new IllegalStateException("No projection generation is available for snapshot loading");
        }
        return generationId;
    }

    private void applyItem(String snapshotId, UUID generationId, AccountSnapshotItem item) {
        if (!item.hasAccount()) {
            throw new IllegalArgumentException("ABS snapshot item does not contain account data");
        }

        AccountSnapshot account = item.getAccount();
        UUID accountId = parseUuid(account.getAccountId(), "account_id");
        if (!account.hasOccurredAt()) {
            throw new IllegalArgumentException("ABS account snapshot does not contain occurred_at");
        }
        if (item.hasBalance() && !accountId.equals(parseUuid(item.getBalance().getAccountId(), "balance.account_id"))) {
            throw new IllegalArgumentException("ABS account and balance snapshot account IDs do not match");
        }

        projectionService.applyAccountSnapshot(new AccountSnapshotEvent(
                "ACCOUNT_SNAPSHOT",
                deterministicEventId(snapshotId, "ACCOUNT", accountId, account.getAccountVersion()),
                ABS_SOURCE_SYSTEM,
                accountId,
                parseUuid(account.getCustomerId(), "customer_id"),
                account.getAccountNumberMasked(),
                account.getAccountType(),
                account.getCurrency(),
                account.getStatus(),
                account.hasOpenedAt() ? toInstant(account.getOpenedAt()) : null,
                account.hasClosedAt() ? toInstant(account.getClosedAt()) : null,
                account.getAccountVersion(),
                toInstant(account.getOccurredAt())
        ), generationId);

        if (item.hasBalance()) {
            BalanceSnapshot balance = item.getBalance();
            if (!balance.hasOccurredAt()) {
                throw new IllegalArgumentException("ABS balance snapshot does not contain occurred_at");
            }
            projectionService.applyBalanceSnapshot(new AccountBalanceSnapshotEvent(
                    "BALANCE_SNAPSHOT",
                    deterministicEventId(snapshotId, "BALANCE", accountId, balance.getBalanceVersion()),
                    ABS_SOURCE_SYSTEM,
                    accountId,
                    new BigDecimal(balance.getCurrentBalance()),
                    new BigDecimal(balance.getAvailableBalance()),
                    new BigDecimal(balance.getBlockedAmount()),
                    balance.getBalanceVersion(),
                    toInstant(balance.getOccurredAt())
            ), generationId);
        }
    }

    private UUID deterministicEventId(String snapshotId, String type, UUID accountId, long version) {
        String value = snapshotId + ":" + type + ":" + accountId + ":" + version;
        return UUID.nameUUIDFromBytes(value.getBytes(StandardCharsets.UTF_8));
    }

    private UUID parseUuid(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("ABS snapshot contains an empty " + field);
        }
        try {
            return UUID.fromString(value);
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException("ABS snapshot contains an invalid " + field, exception);
        }
    }

    private Instant toInstant(Timestamp timestamp) {
        return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
    }
}
