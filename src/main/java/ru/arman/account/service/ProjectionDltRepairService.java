package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity;

@Service
@RequiredArgsConstructor
public class ProjectionDltRepairService {
    private final ProjectionDltRepairAuditService auditService;
    private final ProjectionDltReplayService replayService;

    public RepairResult repairAndReplay(
            UUID generationId,
            String topic,
            int partition,
            long offset,
            String replacementKey,
            String replacementPayload,
            String reason,
            String requestedBy
    ) {
        if (generationId == null || topic == null || topic.isBlank()
                || partition < 0 || offset < 0
                || replacementPayload == null || replacementPayload.isBlank()
                || reason == null || reason.isBlank()
                || requestedBy == null || requestedBy.isBlank()) {
            throw new IllegalArgumentException(
                    "Generation, Kafka position, replacement payload, repair reason and operator are required");
        }

        UUID repairId = auditService.start(
                generationId, topic, partition, offset,
                replacementKey, replacementPayload, reason, requestedBy);

        try {
            ProjectionGenerationDltFailureEntity failure = replayService.replayRepaired(
                    generationId, topic, partition, offset, repairId);
            return new RepairResult(
                    repairId,
                    failure.getId().getGenerationId(),
                    failure.getId().getTopic(),
                    failure.getId().getPartitionId(),
                    failure.getId().getRecordOffset(),
                    failure.getStatus(),
                    failure.getResolvedAt()
            );
        } catch (RuntimeException exception) {
            auditService.markFailed(repairId, exception.getMessage());
            throw exception;
        }
    }

    public record RepairResult(
            UUID repairId,
            UUID generationId,
            String topic,
            Integer partition,
            Long offset,
            String failureStatus,
            java.time.Instant resolvedAt
    ) {
    }
}
