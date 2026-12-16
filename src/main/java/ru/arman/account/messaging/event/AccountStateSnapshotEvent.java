package ru.arman.account.messaging.event;

import java.time.Instant;
import java.util.UUID;

public record AccountStateSnapshotEvent(
        String messageType,
        int schemaVersion,
        UUID requestId,
        UUID snapshotId,
        UUID eventId,
        String sourceSystem,
        UUID accountId,
        long accountVersion,
        long balanceVersion,
        AccountData account,
        BalanceData balance,
        Instant occurredAt
) {
    public record AccountData(
            UUID customerId,
            String accountNumberMasked,
            String accountType,
            String currency,
            String status,
            Instant openedAt,
            Instant closedAt,
            boolean deleted,
            Instant deletedAt
    ) {
    }

    public record BalanceData(
            String currentBalance,
            String availableBalance,
            String blockedAmount
    ) {
    }
}
