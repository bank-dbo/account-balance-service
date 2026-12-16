package ru.arman.account.messaging.event;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record SnapshotControlMessage(
        String messageType,
        int schemaVersion,
        UUID requestId,
        UUID snapshotId,
        String sourceSystem,
        String scope,
        String dataTopic,
        Long totalAccounts,
        Integer partitionCount,
        String checksumAlgorithm,
        List<PartitionManifest> partitions,
        Instant startedAt,
        Instant completedAt,
        Instant expiresAt,
        String failureReason
) {
    public record PartitionManifest(
            int partition,
            long startOffset,
            long endOffsetExclusive,
            long recordCount,
            String checksum
    ) {
    }
}
