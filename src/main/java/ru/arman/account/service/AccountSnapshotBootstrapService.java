package ru.arman.account.service;

import io.grpc.StatusRuntimeException;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.grpc.v1.AccountBalanceSyncServiceGrpc;
import ru.arman.account.grpc.v1.BeginAccountSnapshotRequest;
import ru.arman.account.grpc.v1.BeginAccountSnapshotResponse;
import ru.arman.account.grpc.v1.KafkaPartitionWatermark;
import ru.arman.account.repository.AccountSyncStateRepository;

@Service
@RequiredArgsConstructor
@Slf4j
public class AccountSnapshotBootstrapService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String COMPLETED = "COMPLETED";

    private final AccountBalanceSyncServiceGrpc.AccountBalanceSyncServiceBlockingStub absStub;
    private final AccountSyncStateRepository syncStateRepository;
    private final AccountSyncStatePersistenceService persistenceService;

    @Value("${app.kafka.topics.account-state-updates:account-state-updates}")
    private String expectedKafkaTopic;

    @Value("${app.abs.grpc.snapshot-scope:}")
    private String snapshotScope;

    public AccountSyncStateEntity beginOrResumeSnapshot() {
        AccountSyncStateEntity existing = syncStateRepository.findById(SYNC_NAME).orElse(null);
        if (existing != null) {
            if (COMPLETED.equals(existing.getStatus())) {
                log.info("Account snapshot bootstrap is already completed");
            } else {
                log.info("Resuming account snapshot '{}' with status '{}'",
                        existing.getSnapshotId(), existing.getStatus());
            }
            return existing;
        }

        BeginAccountSnapshotResponse snapshot;
        try {
            snapshot = absStub.withDeadlineAfter(15, TimeUnit.SECONDS)
                    .beginAccountSnapshot(BeginAccountSnapshotRequest.newBuilder()
                            .setScope(snapshotScope)
                            .build());
        } catch (StatusRuntimeException exception) {
            throw new IllegalStateException(
                    "Failed to begin account snapshot in ABS: " + exception.getStatus(), exception);
        }

        validateSnapshot(snapshot);
        AccountSyncStateEntity saved = persistenceService.saveNewSnapshot(snapshot);
        log.info("Started account snapshot '{}' for topic '{}' with {} partition watermarks",
                saved.getSnapshotId(), saved.getKafkaTopic(), snapshot.getPartitionWatermarksCount());
        return saved;
    }

    private void validateSnapshot(BeginAccountSnapshotResponse snapshot) {
        if (snapshot.getSnapshotId().isBlank() || snapshot.getSnapshotId().length() > 128
                || snapshot.getSnapshotToken().isBlank()
                || !expectedKafkaTopic.equals(snapshot.getKafkaTopic())
                || !snapshot.hasCreatedAt() || !snapshot.hasExpiresAt()
                || !Instant.ofEpochSecond(snapshot.getExpiresAt().getSeconds(), snapshot.getExpiresAt().getNanos())
                        .isAfter(Instant.ofEpochSecond(snapshot.getCreatedAt().getSeconds(), snapshot.getCreatedAt().getNanos()))
                || !Instant.ofEpochSecond(snapshot.getExpiresAt().getSeconds(), snapshot.getExpiresAt().getNanos())
                        .isAfter(Instant.now())
                || snapshot.getPartitionWatermarksCount() == 0) {
            throw new IllegalStateException("ABS returned an invalid or expired account snapshot descriptor");
        }

        Set<Integer> partitions = new HashSet<>();
        for (KafkaPartitionWatermark watermark : snapshot.getPartitionWatermarksList()) {
            if (watermark.getPartition() < 0 || watermark.getNextOffsetExclusive() < 0
                    || !partitions.add(watermark.getPartition())) {
                throw new IllegalStateException("ABS returned invalid or duplicate Kafka partition watermarks");
            }
        }
    }
}
