package ru.arman.account.messaging.event;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record AccountRestrictionsSnapshotEvent(
        String eventType,
        UUID eventId,
        String sourceSystem,
        UUID accountId,
        long restrictionsVersion,
        List<RestrictionData> restrictions,
        Instant occurredAt
) implements AccountStateEvent {
    @Override
    public long version() {
        return restrictionsVersion;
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
