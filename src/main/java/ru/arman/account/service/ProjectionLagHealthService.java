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

    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationDltFailureRepository dltFailureRepository;
    private final PostgresLockTimeoutConfigurer lockTimeoutConfigurer;

    @Transactional
    public void updateLagHealth(UUID expectedGenerationId, long maxLag, long maxAllowedLag, String details) {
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

        boolean lagDegraded = generation.getHealthReason() != null
                && generation.getHealthReason().startsWith(LAG_HEALTH_REASON_PREFIX);
        boolean dltDegraded = generation.getHealthReason() != null
                && generation.getHealthReason().startsWith("DLT:");

        if (maxLag > maxAllowedLag) {
            if (HEALTHY.equals(generation.getHealthStatus()) || lagDegraded || dltDegraded) {
                generation.setHealthStatus(DEGRADED);
                generation.setHealthReason(LAG_HEALTH_REASON_PREFIX
                        + " maximum partition lag is " + maxLag
                        + " records, exceeding the configured threshold of " + maxAllowedLag
                        + "; " + details);
                generationRepository.save(generation);
            }
            return;
        }

        // Clear only a degradation owned by this monitor. Integrity and DLT incidents
        // must remain degraded until their own recovery procedures complete.
        if (DEGRADED.equals(generation.getHealthStatus()) && lagDegraded
                && dltFailureRepository.countByIdGenerationIdAndStatus(expectedGenerationId, "UNRESOLVED") == 0) {
            generation.setHealthStatus(HEALTHY);
            generation.setHealthReason(null);
            generationRepository.save(generation);
        }
    }
}
