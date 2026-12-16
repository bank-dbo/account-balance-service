package ru.arman.account.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class SnapshotControlKafkaErrorConfiguration {

    @Bean
    public DefaultErrorHandler snapshotControlErrorHandler() {
        // Control records are part of the synchronization protocol. Skipping one would
        // invalidate the persisted offset watermark, so a failed record blocks its partition.
        return new DefaultErrorHandler(new FixedBackOff(1_000L, Long.MAX_VALUE));
    }
}
