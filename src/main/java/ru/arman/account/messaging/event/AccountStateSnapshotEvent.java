package ru.arman.account.messaging.event;

import java.time.Instant;
import java.util.List;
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
        long restrictionsVersion,
        AccountData account,
        BalanceData balance,
        List<RestrictionData> restrictions,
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

    public record RestrictionData(
            UUID restrictionId,
            String restrictionType,
            String reasonCode,
            String description,
            Instant startedAt
    ) {
    }
}
