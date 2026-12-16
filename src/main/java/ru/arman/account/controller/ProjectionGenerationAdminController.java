package ru.arman.account.controller;

import java.time.Instant;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.service.ProjectionGenerationAbortService;
import ru.arman.account.service.ProjectionGenerationActivationService;
import ru.arman.account.service.ProjectionGenerationService;

@RestController
@RequiredArgsConstructor
@RequestMapping("/internal/api/v1/projection-generations")
public class ProjectionGenerationAdminController {

    private final ProjectionGenerationActivationService activationService;
    private final ProjectionGenerationService generationService;
    private final ProjectionGenerationAbortService abortService;
    private final ProjectionGenerationRepository generationRepository;

    @PostMapping
    public CreateGenerationResponse createGeneration() {
        UUID generationId = generationService.createGeneration();
        return new CreateGenerationResponse(generationId, "SNAPSHOT_REQUESTED");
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

    @PostMapping("/{generationId}/activate")
    public ActivationResponse activateGeneration(@PathVariable UUID generationId) {
        var result = activationService.activate(generationId);
        return new ActivationResponse(
                result.previousGenerationId(),
                result.activeGenerationId(),
                result.activatedAt()
        );
    }

    public record CreateGenerationResponse(UUID generationId, String status) {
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

    public record ActivationResponse(
            UUID previousGenerationId,
            UUID activeGenerationId,
            Instant activatedAt
    ) {
    }
}
