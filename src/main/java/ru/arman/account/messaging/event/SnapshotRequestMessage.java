package ru.arman.account.messaging.event;

import java.time.Instant;
import java.util.UUID;

public record SnapshotRequestMessage(
        String messageType,
        int schemaVersion,
        UUID requestId,
        String scope,
        String reason,
        Instant requestedAt
) {
}
