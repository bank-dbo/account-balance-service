package ru.arman.account.service;

import java.util.UUID;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.entity.ProjectionSnapshotRequestEntity;

/** Enforces the supported lifecycle for importing a full account snapshot. */
public final class SnapshotGenerationPolicy {
    private static final UUID INITIAL_GENERATION_ID =
            UUID.fromString("00000000-0000-0000-0000-000000000001");

    private SnapshotGenerationPolicy() {
    }

    public static void assertAllowed(
            ProjectionGenerationEntity generation,
            ProjectionSnapshotRequestEntity request
    ) {
        boolean initialGeneration = INITIAL_GENERATION_ID.equals(generation.getGenerationId());
        String status = generation.getStatus();
        String reason = request.getReason();

        if (initialGeneration && "ACTIVE".equals(status) && "INITIAL_SYNC".equals(reason)) {
            return;
        }
        if (!initialGeneration
                && ("SNAPSHOT_REQUESTED".equals(status) || "SNAPSHOT_LOADING".equals(status))
                && "REBUILD".equals(reason)) {
            return;
        }

        throw new IllegalStateException("Snapshot import is not allowed for generation "
                + generation.getGenerationId() + " with status " + status + " and reason " + reason);
    }
}
