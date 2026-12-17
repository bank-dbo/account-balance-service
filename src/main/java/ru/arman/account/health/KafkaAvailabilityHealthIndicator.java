package ru.arman.account.health;

import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.AdminClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;

@Component("kafkaAvailabilityHealthIndicator")
@RequiredArgsConstructor
@Slf4j
public class KafkaAvailabilityHealthIndicator implements HealthIndicator {
    private final AdminClient adminClient;

    @Value("${app.kafka.health-check-timeout:2s}")
    private java.time.Duration timeout;

    private volatile boolean available;
    private volatile boolean checked;
    private volatile String lastError = "Kafka availability has not been checked yet";

    @Scheduled(
            initialDelayString = "${app.kafka.health-check-initial-delay:0}",
            fixedDelayString = "${app.kafka.health-check-interval:5000}"
    )
    public void checkKafkaAvailability() {
        try {
            var nodes = adminClient.describeCluster().nodes().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (nodes == null || nodes.isEmpty()) {
                throw new IllegalStateException("Kafka returned no broker nodes");
            }
            boolean wasAvailable = available;
            boolean wasChecked = checked;
            available = true;
            lastError = null;
            checked = true;
            if (!wasAvailable && wasChecked) {
                log.info("Kafka broker connectivity has been restored");
            }
        } catch (Exception exception) {
            boolean wasAvailable = available;
            String currentError = exception.getClass().getSimpleName();
            available = false;
            if (wasAvailable || !checked) {
                log.warn("Kafka broker is not available: {}", currentError, exception);
            }
            lastError = currentError;
            checked = true;
        }
    }

    public boolean isAvailable() {
        return available;
    }

    public void assertAvailable() {
        if (!available) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "Kafka is temporarily unavailable; account projection freshness cannot be guaranteed");
        }
    }

    @Override
    public Health health() {
        if (!available) {
            return Health.down()
                    .withDetail("reason", lastError)
                    .build();
        }
        return Health.up().withDetail("brokerConnectivity", "AVAILABLE").build();
    }
}
