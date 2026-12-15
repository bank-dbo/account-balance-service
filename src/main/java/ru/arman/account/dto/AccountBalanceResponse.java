package ru.arman.account.dto;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record AccountBalanceResponse(
        UUID accountId,
        String currency,
        BigDecimal currentBalance,
        BigDecimal availableBalance,
        BigDecimal blockedAmount,
        long balanceVersion,
        Instant lastUpdatedAt,
        String dataSource
) {}
