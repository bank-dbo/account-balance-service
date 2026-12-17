package ru.arman.account.config;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.listener.BackOffHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
@RequiredArgsConstructor
public class SnapshotControlKafkaErrorConfiguration {
    private final BackOffHandler backOffHandler;

    @Bean
    public DefaultErrorHandler snapshotControlErrorHandler() {
        // Control records are part of the synchronization protocol; skipping one would invalidate the persisted offset watermark.
        // Pause the listener container during retries so the consumer thread keeps polling
        // and heartbeating without busy-waiting on the failed database operation.
        return new DefaultErrorHandler(
                null,
                new FixedBackOff(1_000L, Long.MAX_VALUE),
                backOffHandler
        );
    }
}
