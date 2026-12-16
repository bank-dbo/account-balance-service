package ru.arman.account.dto;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record AccountResponse(
        UUID accountId,
        String accountNumberMasked,
        String accountType,
        String currency,
        String status,
        Instant openedAt,
        Instant closedAt,
        long accountVersion,
        Instant lastUpdatedAt,
        List<AccountRestrictionResponse> restrictions
) {}
