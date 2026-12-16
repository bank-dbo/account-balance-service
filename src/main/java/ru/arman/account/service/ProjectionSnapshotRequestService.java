package ru.arman.account.service;

import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.entity.ProjectionSnapshotRequestEntity;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;

@Service
@RequiredArgsConstructor
public class ProjectionSnapshotRequestService {
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionSnapshotRequestRepository requestRepository;
    private final SnapshotKafkaOffsetCaptureService offsetCaptureService;

    @Transactional
    public UUID requestSnapshot(UUID generationId, String reason) {
        ProjectionSnapshotRequestEntity existing = requestRepository.findByGenerationId(generationId).orElse(null);
        if (existing != null) {
            if (existing.getLiveStartOffsets() == null
                    || existing.getSnapshotDataStartOffsets() == null
                    || existing.getSnapshotControlStartOffsets() == null) {
                offsetCaptureService.capture(existing.getRequestId());
            }
            return existing.getRequestId();
        }

        ProjectionGenerationEntity generation = generationRepository.findById(generationId)
                .orElseThrow(() -> new IllegalArgumentException("Projection generation not found: " + generationId));

        ProjectionSnapshotRequestEntity request = new ProjectionSnapshotRequestEntity();
        request.setRequestId(UUID.randomUUID());
        request.setGenerationId(generationId);
        request.setScope("ALL_ACCOUNTS");
        request.setReason(reason);
        request.setStatus("PENDING");
        request.setRequestedAt(Instant.now());
        request.setUpdatedAt(Instant.now());
        requestRepository.save(request);
        offsetCaptureService.capture(request.getRequestId());

        if (!"ACTIVE".equals(generation.getStatus())) {
            generation.setStatus("SNAPSHOT_REQUESTED");
            generationRepository.save(generation);
        }
        return request.getRequestId();
    }
}
