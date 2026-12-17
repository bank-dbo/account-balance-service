package ru.arman.account.health;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.ProjectionSnapshotManifestRepository;
import ru.arman.account.repository.ProjectionSnapshotPartitionRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;
import ru.arman.account.service.ProjectionLagMonitor;

@Component("projectionHealthIndicator")
@RequiredArgsConstructor
public class ProjectionHealthIndicator implements HealthIndicator {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final String ACTIVE = "ACTIVE";
    private static final String HEALTHY = "HEALTHY";
    private static final String COMPLETED = "COMPLETED";
    private static final String VALID = "VALID";

    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationKafkaContainerManager liveContainerManager;
    private final ProjectionLagMonitor projectionLagMonitor;
    private final ProjectionSnapshotRequestRepository snapshotRequestRepository;
    private final ProjectionSnapshotManifestRepository snapshotManifestRepository;
    private final ProjectionSnapshotPartitionRepository snapshotPartitionRepository;

    @Override
    public Health health() {
        ProjectionControlEntity control = controlRepository.findById(CONTROL_KEY).orElse(null);
        if (control == null || control.getActiveGenerationId() == null) {
            return Health.down()
                    .withDetail("reason", "Active projection generation is not configured")
                    .build();
        }

        UUID generationId = control.getActiveGenerationId();
        ProjectionGenerationEntity generation = generationRepository.findById(generationId).orElse(null);
        if (generation == null || !ACTIVE.equals(generation.getStatus())) {
            return Health.down()
                    .withDetail("generationId", generationId)
                    .withDetail("reason", "Projection control does not reference an ACTIVE generation")
                    .build();
        }

        if (!HEALTHY.equals(generation.getHealthStatus())) {
            String reason = generation.getHealthReason() != null
                    ? generation.getHealthReason()
                    : generation.getLastError();
            return Health.status("DEGRADED")
                    .withDetail("generationId", generationId)
                    .withDetail("generationStatus", generation.getStatus())
                    .withDetail("healthStatus", generation.getHealthStatus())
                    .withDetail("reason", reason)
                    .build();
        }

        if (!liveContainerManager.isRunning(generationId)) {
            return Health.status("DEGRADED")
                    .withDetail("generationId", generationId)
                    .withDetail("reason", "Active projection live Kafka consumer is not running")
                    .build();
        }

        if (!projectionLagMonitor.isMeasurementFresh(generationId)) {
            return Health.status("DEGRADED")
                    .withDetail("generationId", generationId)
                    .withDetail("reason", "Active projection Kafka lag measurement is unavailable or stale")
                    .build();
        }

        var request = snapshotRequestRepository.findByGenerationId(generationId).orElse(null);
        if (request == null || !COMPLETED.equals(request.getStatus())) {
            return degraded(generationId, "Initial account snapshot has not completed");
        }

        var manifest = snapshotManifestRepository.findById(request.getRequestId()).orElse(null);
        if (manifest == null) {
            return degraded(generationId, "Completed snapshot manifest is missing");
        }

        var partitions = snapshotPartitionRepository.findAllByIdRequestId(request.getRequestId());
        if (partitions.size() != manifest.getPartitionCount()
                || partitions.stream().anyMatch(partition -> !VALID.equals(partition.getValidationStatus()))) {
            return degraded(generationId, "Snapshot partitions have not all passed validation");
        }

        long validatedAccountCount = partitions.stream()
                .map(partition -> partition.getActualRecordCount())
                .reduce(0L, (left, right) -> Math.addExact(left, right));
        if (validatedAccountCount != manifest.getTotalAccounts()) {
            return degraded(generationId, "Validated snapshot account count does not match the manifest");
        }

        return Health.up()
                .withDetail("generationId", generationId)
                .withDetail("generationStatus", generation.getStatus())
                .withDetail("healthStatus", generation.getHealthStatus())
                .build();
    }

    private Health degraded(UUID generationId, String reason) {
        return Health.status("DEGRADED")
                .withDetail("generationId", generationId)
                .withDetail("reason", reason)
                .build();
    }
}
