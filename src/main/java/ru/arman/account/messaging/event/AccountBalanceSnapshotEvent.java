package ru.arman.account.messaging.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record AccountBalanceSnapshotEvent(
        String eventType,
        UUID eventId,
        String sourceSystem,
        UUID accountId,
        BigDecimal currentBalance,
        BigDecimal availableBalance,
        BigDecimal blockedAmount,
        long balanceVersion,
        Instant occurredAt
) implements AccountStateEvent {
    @Override
    public long version() {
        return balanceVersion;
    }
}
