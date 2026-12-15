package ru.arman.account.messaging.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record AccountBalanceSnapshotEvent(
        UUID eventId,
        String sourceSystem,
        UUID accountId,
        BigDecimal currentBalance,
        BigDecimal availableBalance,
        BigDecimal blockedAmount,
        long balanceVersion,
        Instant occurredAt
) {}
