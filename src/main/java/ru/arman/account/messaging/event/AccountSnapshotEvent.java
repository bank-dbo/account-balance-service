package ru.arman.account.messaging.event;

import java.time.Instant;
import java.util.UUID;

public record AccountSnapshotEvent(
        String eventType,
        UUID eventId,
        String sourceSystem,
        UUID accountId,
        UUID customerId,
        String accountNumberMasked,
        String accountType,
        String currency,
        String status,
        Instant openedAt,
        Instant closedAt,
        boolean deleted,
        Instant deletedAt,
        long accountVersion,
        Instant occurredAt
) implements AccountStateEvent {
    @Override
    public long version() {
        return accountVersion;
    }
}
