package ru.arman.account.config;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.FixedBackOff;
import ru.arman.account.service.ProjectionDltFailureService;

@Component
@RequiredArgsConstructor
public class ProjectionDltErrorHandlerFactory {
    private final KafkaTemplate<String, Object> dltKafkaTemplate;
    private final ProjectionDltFailureService dltFailureService;

    @Value("${app.kafka.topics.account-state-updates-dlt:account-state-updates.DLT}")
    private String dltTopic;

    public DefaultErrorHandler create(UUID generationId) {
        if (generationId == null) {
            throw new IllegalArgumentException("Projection generation ID must not be null");
        }

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                dltKafkaTemplate,
                (record, exception) -> new TopicPartition(dltTopic, record.partition())
        );
        recoverer.setFailIfSendResultIsError(true);
        recoverer.setHeadersFunction((record, exception) -> new RecordHeaders().add(
                "dbo-generation-id",
                generationId.toString().getBytes(StandardCharsets.UTF_8)
        ));

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                (record, exception) -> {
                    // Persist the failure only after Kafka confirms the DLT publish.
                    // Otherwise a failed DLT send could leave a false unresolved failure
                    // and degrade the active projection even though no DLT record exists.
                    recoverer.accept(record, exception);
                    dltFailureService.recordFailure(generationId, record, exception);
                },
                new FixedBackOff(1_000L, 3L)
        );
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class);
        return errorHandler;
    }
}
