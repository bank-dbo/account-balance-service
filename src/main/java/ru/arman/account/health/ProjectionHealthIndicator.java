package ru.arman.account.health;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Component("projectionHealthIndicator")
@RequiredArgsConstructor
public class ProjectionHealthIndicator implements HealthIndicator {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final String ACTIVE = "ACTIVE";
    private static final String HEALTHY = "HEALTHY";

    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;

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
            return Health.status("DEGRADED")
                    .withDetail("generationId", generationId)
                    .withDetail("generationStatus", generation.getStatus())
                    .withDetail("healthStatus", generation.getHealthStatus())
                    .withDetail("reason", generation.getHealthReason())
                    .build();
        }

        return Health.up()
                .withDetail("generationId", generationId)
                .withDetail("generationStatus", generation.getStatus())
                .withDetail("healthStatus", generation.getHealthStatus())
                .build();
    }
}
