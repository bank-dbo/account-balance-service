package ru.arman.account.service;

import java.time.Instant;
import java.util.UUID;
import java.util.List;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.ProjectionGenerationDltRepairEntity;
import ru.arman.account.repository.ProjectionGenerationDltRepairRepository;

@Service
@RequiredArgsConstructor
public class ProjectionDltRepairAuditService {
    private final ProjectionGenerationDltRepairRepository repairRepository;

    @Transactional(readOnly = true)
    public List<ProjectionGenerationDltRepairEntity> findHistory(UUID generationId) {
        return repairRepository.findAllByGenerationIdOrderByCreatedAtDesc(generationId);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public UUID start(
            UUID generationId,
            String topic,
            int partition,
            long offset,
            String replacementKey,
            String replacementPayload,
            String reason,
            String requestedBy
    ) {
        ProjectionGenerationDltRepairEntity repair = new ProjectionGenerationDltRepairEntity();
        repair.setRepairId(UUID.randomUUID());
        repair.setGenerationId(generationId);
        repair.setTopic(topic);
        repair.setPartitionId(partition);
        repair.setRecordOffset(offset);
        repair.setReplacementRecordKey(replacementKey);
        repair.setReplacementRecordPayload(replacementPayload);
        repair.setReason(reason);
        repair.setRequestedBy(requestedBy);
        repair.setStatus("SUBMITTED");
        repairRepository.saveAndFlush(repair);
        return repair.getRepairId();
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void markFailed(UUID repairId, String message) {
        repairRepository.findById(repairId).ifPresent(repair -> {
            repair.setStatus("FAILED");
            repair.setCompletedAt(Instant.now());
            repair.setFailureMessage(message == null ? "Repair replay failed" : truncate(message, 4000));
        });
    }

    private String truncate(String value, int maxLength) {
        return value.length() <= maxLength ? value : value.substring(0, maxLength);
    }
}
