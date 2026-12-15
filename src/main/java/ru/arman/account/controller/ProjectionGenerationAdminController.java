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
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import ru.arman.account.entity.ProjectionGenerationCutoverRequestEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.repository.ProjectionGenerationCutoverRequestRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.service.ProjectionCutoverBarrierRequestService;
import ru.arman.account.service.ProjectionGenerationActivationService;
import ru.arman.account.service.ProjectionGenerationAbortService;
import ru.arman.account.service.AccountSyncBootstrapCoordinator;
import ru.arman.account.service.ProjectionGenerationService;

@RestController
@RequiredArgsConstructor
@RequestMapping("/internal/api/v1/projection-generations")
public class ProjectionGenerationAdminController {

    private final ProjectionCutoverBarrierRequestService cutoverBarrierRequestService;
    private final ProjectionGenerationCutoverRequestRepository cutoverRequestRepository;
    private final ProjectionGenerationActivationService activationService;
    private final ProjectionGenerationService generationService;
    private final ProjectionGenerationAbortService abortService;
    private final ProjectionGenerationRepository generationRepository;
    private final AccountSyncBootstrapCoordinator bootstrapCoordinator;

    @PostMapping
    public CreateGenerationResponse createGeneration() {
        UUID generationId = generationService.createGeneration();
        return new CreateGenerationResponse(generationId, "BUILDING");
    }

    @PostMapping("/{generationId}/start")
    public GenerationStartedResponse startGeneration(@PathVariable UUID generationId) {
        String status = bootstrapCoordinator.startBuildingGeneration(generationId);
        return new GenerationStartedResponse(generationId, status);
    }

    @GetMapping("/{generationId}")
    public GenerationStatusResponse getGeneration(@PathVariable UUID generationId) {
        ProjectionGenerationEntity generation = generationRepository.findById(generationId)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Projection generation not found: " + generationId));
        return new GenerationStatusResponse(
                generation.getGenerationId(),
                generation.getStatus(),
                generation.getSnapshotId(),
                generation.getSnapshotExpiresAt(),
                generation.getCreatedAt(),
                generation.getCompletedAt(),
                generation.getActivatedAt(),
                generation.getRetiredAt(),
                generation.getLastError()
        );
    }

    @PostMapping("/{generationId}/fail")
    public GenerationFailedResponse failGeneration(
            @PathVariable UUID generationId,
            @RequestBody(required = false) FailGenerationRequest request
    ) {
        String reason = request == null ? "Generation build was aborted by operator" : request.reason();
        abortService.abort(generationId, reason);
        return new GenerationFailedResponse(generationId, "FAILED");
    }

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

    public record CreateGenerationResponse(UUID generationId, String status) {
    }

    public record GenerationStartedResponse(UUID generationId, String status) {
    }

    public record GenerationStatusResponse(
            UUID generationId,
            String status,
            String snapshotId,
            Instant snapshotExpiresAt,
            Instant createdAt,
            Instant completedAt,
            Instant activatedAt,
            Instant retiredAt,
            String lastError
    ) {
    }

    public record FailGenerationRequest(String reason) {
    }

    public record GenerationFailedResponse(UUID generationId, String status) {
    }

    public record GenerationReadyResponse(UUID generationId, String status) {
    }

    public record ActivationResponse(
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
