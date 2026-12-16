package ru.arman.account.dto;

import java.time.Instant;
import java.util.UUID;

public record AccountRestrictionResponse(
        UUID restrictionId,
        String restrictionType,
        String reasonCode,
        String description,
        Instant startedAt
) {}
