package ru.arman.account.controller;

import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.arman.account.entity.ProjectionGenerationCutoverRequestEntity;
import ru.arman.account.repository.ProjectionGenerationCutoverRequestRepository;
import ru.arman.account.service.ProjectionCutoverBarrierRequestService;

@RestController
@RequiredArgsConstructor
@RequestMapping("/internal/api/v1/projection-generations")
public class ProjectionGenerationAdminController {

    private final ProjectionCutoverBarrierRequestService cutoverBarrierRequestService;
    private final ProjectionGenerationCutoverRequestRepository cutoverRequestRepository;

    @PostMapping("/{generationId}/cutover-barrier")
    public CutoverBarrierRequestResponse requestCutoverBarrier(@PathVariable UUID generationId) {
        cutoverBarrierRequestService.requestAndRegister(generationId);

        ProjectionGenerationCutoverRequestEntity request = cutoverRequestRepository.findById(generationId)
                .orElseThrow(() -> new IllegalStateException(
                        "Cutover request was not persisted for generation " + generationId
                ));

        return CutoverBarrierRequestResponse.from(request);
    }

    public record CutoverBarrierRequestResponse(
            UUID generationId,
            String snapshotId,
            String cutoverRequestId,
            String kafkaTopic,
            String status,
            String barrierId,
            Instant requestedAt,
            Instant registeredAt
    ) {
        private static CutoverBarrierRequestResponse from(ProjectionGenerationCutoverRequestEntity entity) {
            return new CutoverBarrierRequestResponse(
                    entity.getGenerationId(),
                    entity.getSnapshotId(),
                    entity.getCutoverRequestId(),
                    entity.getKafkaTopic(),
                    entity.getStatus(),
                    entity.getBarrierId(),
                    entity.getRequestedAt(),
                    entity.getRegisteredAt()
            );
        }
    }
}
