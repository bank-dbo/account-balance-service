package ru.arman.account.service;

import java.time.Instant;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity.DltFailureId;
import ru.arman.account.repository.ProjectionGenerationDltFailureRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Slf4j
@Service
@RequiredArgsConstructor
public class ProjectionDltFailureService {
    private static final String UNRESOLVED = "UNRESOLVED";
    private static final List<String> TRACKED_GENERATION_STATUSES = List.of(
            "ACTIVE",
            "BUILDING",
            "SNAPSHOT_LOADING",
            "SNAPSHOT_EXPIRED",
            "CATCHING_UP",
            "READY_TO_ACTIVATE"
    );

    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationDltFailureRepository failureRepository;

    @Transactional
    public void recordFailure(ConsumerRecord<?, ?> record, Exception exception) {
        String exceptionType = exception.getClass().getName();
        String exceptionMessage = rootCauseMessage(exception);

        generationRepository.findAllByStatusIn(TRACKED_GENERATION_STATUSES).forEach(generation -> {
            DltFailureId id = new DltFailureId(
                    generation.getGenerationId(),
                    record.topic(),
                    record.partition(),
                    record.offset()
            );

            ProjectionGenerationDltFailureEntity failure = failureRepository.findById(id)
                    .orElseGet(() -> {
                        ProjectionGenerationDltFailureEntity created = new ProjectionGenerationDltFailureEntity();
                        created.setId(id);
                        return created;
                    });

            failure.setExceptionType(truncate(exceptionType, 500));
            failure.setExceptionMessage(truncate(exceptionMessage, 4000));
            failure.setStatus(UNRESOLVED);
            failure.setLastSeenAt(Instant.now());
            failureRepository.save(failure);

            log.warn(
                    "Kafka record marked as unresolved DLT failure: generation={}, topic={}, partition={}, offset={}",
                    generation.getGenerationId(), record.topic(), record.partition(), record.offset()
            );
        });
    }

    private String rootCauseMessage(Throwable throwable) {
        Throwable root = throwable;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getMessage() == null ? root.getClass().getName() : root.getMessage();
    }

    private String truncate(String value, int maxLength) {
        if (value == null || value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength);
    }
}
