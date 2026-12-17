package ru.arman.account.config;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientConnectionException;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.BackOffHandler;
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
    private final BackOffHandler backOffHandler;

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
                new FixedBackOff(1_000L, 3L),
                backOffHandler
        );
        errorHandler.setBackOffFunction((record, exception) ->
                isTransientDatabaseConnectivityFailure(exception)
                        ? new DatabaseConnectivityBackOff()
                        : new FixedBackOff(1_000L, 3L)
        );
        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class);
        return errorHandler;
    }

    private boolean isTransientDatabaseConnectivityFailure(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof SQLException sqlException) {
                String sqlState = sqlException.getSQLState();

                // SQLState class 08 is the JDBC-defined connection-exception class.
                if (sqlState != null) {
                    if (sqlState.startsWith("08")
                            || "57P01".equals(sqlState)
                            || "57P02".equals(sqlState)
                            || "57P03".equals(sqlState)) {
                        // PostgreSQL administrative shutdown, crash shutdown, and startup
                        // rejection are transient database-availability conditions.
                        return true;
                    }
                } else if (sqlException instanceof SQLTransientConnectionException
                        || sqlException instanceof SQLRecoverableException) {
                    // Some drivers do not provide SQLState for recoverable connection failures.
                    return true;
                }
            }

            if (current.getCause() == current) {
                break;
            }
            current = current.getCause();
        }
        return false;
    }
}
