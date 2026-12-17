package ru.arman.account.config;

import lombok.RequiredArgsConstructor;
import org.springframework.kafka.listener.BackOffHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
@RequiredArgsConstructor
public class SnapshotDataKafkaErrorConfiguration {
    private final BackOffHandler backOffHandler;

    @Bean
    public DefaultErrorHandler snapshotDataErrorHandler() {
        // Snapshot corruption must block the partition; do not skip records or allow an incomplete manifest to validate.
        // Pause the listener container during retries so the consumer thread keeps polling
        // and heartbeating without busy-waiting on the failed database operation.
        return new DefaultErrorHandler(
                null,
                new FixedBackOff(1_000L, Long.MAX_VALUE),
                backOffHandler
        );
    }
}
