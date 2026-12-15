package ru.arman.account.controller;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.arman.account.entity.ProjectionGenerationCutoverRequestEntity;
import ru.arman.account.repository.ProjectionGenerationCutoverRequestRepository;
import ru.arman.account.service.ProjectionCutoverBarrierRequestService;
import ru.arman.account.service.ProjectionGenerationActivationService;
import ru.arman.account.service.ProjectionGenerationService;

@RestController
@RequiredArgsConstructor
@RequestMapping("/internal/api/v1/projection-generations")
public class ProjectionGenerationAdminController {

    private final ProjectionCutoverBarrierRequestService cutoverBarrierRequestService;
    private final ProjectionGenerationCutoverRequestRepository cutoverRequestRepository;
    private final ProjectionGenerationActivationService activationService;
    private final ProjectionGenerationService generationService;

    @PostMapping("/{generationId}/cutover-barrier")
    public ResponseEntity<CutoverBarrierRequestResponse> requestCutoverBarrier(
            @PathVariable UUID generationId
    ) {
        try {
            cutoverBarrierRequestService.requestAndRegister(generationId);
            return ResponseEntity.ok(loadResponse(generationId));
        } catch (StatusRuntimeException exception) {
            if (!isTransientAbsFailure(exception)) {
                throw exception;
            }
            // The request and idempotency key were committed before the RPC.
            // A retry of this endpoint safely repeats the same ABS operation.
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(loadResponse(generationId));
        }
    }

    @GetMapping("/{generationId}/cutover-barrier")
    public CutoverBarrierRequestResponse getCutoverBarrierStatus(@PathVariable UUID generationId) {
        return loadResponse(generationId);
    }

    @PostMapping("/{generationId}/ready")
    public GenerationReadyResponse markGenerationReady(@PathVariable UUID generationId) {
        generationService.markReadyToActivate(generationId);
        return new GenerationReadyResponse(generationId, "READY_TO_ACTIVATE");
    }

    @PostMapping("/{generationId}/activate")
    public ActivationResponse activateGeneration(@PathVariable UUID generationId) {
        var result = activationService.activate(generationId);
        return new ActivationResponse(
                result.previousGenerationId(),
                result.activeGenerationId(),
                result.activatedAt()
        );
    }

    private CutoverBarrierRequestResponse loadResponse(UUID generationId) {
        ProjectionGenerationCutoverRequestEntity request = cutoverRequestRepository.findById(generationId)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Cutover request not found for generation " + generationId
                ));
        return CutoverBarrierRequestResponse.from(request);
    }

    private boolean isTransientAbsFailure(StatusRuntimeException exception) {
        Status.Code code = exception.getStatus().getCode();
        return code == Status.Code.UNAVAILABLE
                || code == Status.Code.DEADLINE_EXCEEDED
                || code == Status.Code.RESOURCE_EXHAUSTED;
    }

    public record GenerationReadyResponse(UUID generationId, String status) {\n    }\n\n    public record ActivationResponse(
            UUID previousGenerationId,
            UUID activeGenerationId,
            Instant activatedAt
    ) {
    }

    public record CutoverBarrierRequestResponse(
            UUID generationId,
            String snapshotId,
            String cutoverRequestId,
            String kafkaTopic,
            String status,
            String barrierId,
            String lastError,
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
                    entity.getLastError(),
                    entity.getRequestedAt(),
                    entity.getRegisteredAt()
            );
        }
    }
}
