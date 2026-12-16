package ru.arman.account.messaging.event;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record SnapshotRequestMessage(
        String messageType,
        int schemaVersion,
        UUID requestId,
        String scope,
        String reason,
        Map<Integer, Long> liveStartOffsets,
        Map<Integer, Long> snapshotDataStartOffsets,
        Map<Integer, Long> snapshotControlStartOffsets,
        Instant requestedAt
) {
}
