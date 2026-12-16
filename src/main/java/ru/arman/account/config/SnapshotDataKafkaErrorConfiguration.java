package ru.arman.account.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class SnapshotDataKafkaErrorConfiguration {

    @Bean
    public DefaultErrorHandler snapshotDataErrorHandler() {
        // Snapshot corruption must stop the partition; sending it to DLT and continuing
        // would make the manifest count/checksum impossible to validate.
        return new DefaultErrorHandler(new FixedBackOff(1_000L, Long.MAX_VALUE));
    }
}
