package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.ProjectionGenerationDltFailureRepository;

@Service
@RequiredArgsConstructor
public class ProjectionLagHealthService {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final String ACTIVE = "ACTIVE";
    private static final String HEALTHY = "HEALTHY";
    private static final String DEGRADED = "DEGRADED";
    private static final String LAG_HEALTH_REASON_PREFIX = "KAFKA_LAG:";
    private static final String STALLED_HEALTH_REASON_PREFIX = "KAFKA_CONSUMER_STALLED:";
    private static final String DLT_HEALTH_REASON_PREFIX = "DLT:";

    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationDltFailureRepository dltFailureRepository;
    private final PostgresLockTimeoutConfigurer lockTimeoutConfigurer;

    @Transactional
    public void updateLagHealth(
            UUID expectedGenerationId,
            long maxLag,
            long maxAllowedLag,
            boolean consumerStalled,
            boolean consumerRetrying,
            String details
    ) {
        lockTimeoutConfigurer.apply();
        var control = controlRepository.findByControlKeyForShare(CONTROL_KEY).orElse(null);
        if (control == null || !expectedGenerationId.equals(control.getActiveGenerationId())) {
            return;
        }

        ProjectionGenerationEntity generation = generationRepository
                .findByIdForUpdate(expectedGenerationId).orElse(null);
        if (generation == null || !ACTIVE.equals(generation.getStatus())) {
            return;
        }

        String healthReason = generation.getHealthReason();
        boolean lagDegraded = startsWith(healthReason, LAG_HEALTH_REASON_PREFIX);
        boolean stalledDegraded = startsWith(healthReason, STALLED_HEALTH_REASON_PREFIX);
        boolean monitorOwnedDegradation = lagDegraded || stalledDegraded;
        boolean dltDegraded = startsWith(healthReason, DLT_HEALTH_REASON_PREFIX);
        boolean lagExceeded = maxLag > maxAllowedLag;

        if (lagExceeded || consumerStalled) {
            // Never replace a DLT or independent integrity incident with a monitor-owned reason.
            if (!dltDegraded && (HEALTHY.equals(generation.getHealthStatus()) || monitorOwnedDegradation)) {
                generation.setHealthStatus(DEGRADED);
                generation.setHealthReason(lagExceeded
                        ? LAG_HEALTH_REASON_PREFIX + " maximum partition lag is " + maxLag
                                + " offsets, exceeding the configured threshold of " + maxAllowedLag
                                + "; " + details
                        : STALLED_HEALTH_REASON_PREFIX + " pending Kafka offsets have made no durable progress "
                                + "within the applicable consumer/rebalance timeout; " + details);
                generationRepository.save(generation);
            }
            return;
        }

        // Clear only a degradation owned by this monitor. Integrity and DLT incidents
        // must remain degraded until their own recovery procedures complete.
        if (!consumerRetrying && DEGRADED.equals(generation.getHealthStatus()) && monitorOwnedDegradation
                && dltFailureRepository.countByIdGenerationIdAndStatus(expectedGenerationId, "UNRESOLVED") == 0) {
            generation.setHealthStatus(HEALTHY);
            generation.setHealthReason(null);
            generationRepository.save(generation);
        }
    }

    private boolean startsWith(String value, String prefix) {
        return value != null && value.startsWith(prefix);
    }
}
