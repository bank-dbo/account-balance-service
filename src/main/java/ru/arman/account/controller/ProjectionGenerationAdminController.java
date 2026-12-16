package ru.arman.account.controller;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.service.ProjectionDltReplayService;
import ru.arman.account.service.ProjectionDltRepairService;
import ru.arman.account.service.ProjectionDltRepairAuditService;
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
    private final ProjectionDltReplayService dltReplayService;
    private final ProjectionDltRepairService dltRepairService;
    private final ProjectionDltRepairAuditService dltRepairAuditService;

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
                generation.getHealthStatus(),
                generation.getHealthReason(),
                generation.getSnapshotId(),
                generation.getSnapshotExpiresAt(),
                generation.getCreatedAt(),
                generation.getCompletedAt(),
                generation.getActivatedAt(),
                generation.getRetiredAt(),
                generation.getLastError()
        );
    }

    @GetMapping("/{generationId}/dlt-failures")
    public List<DltFailureResponse> getUnresolvedDltFailures(@PathVariable UUID generationId) {
        return dltReplayService.findUnresolved(generationId).stream()
                .map(ProjectionGenerationAdminController::toDltFailureResponse)
                .toList();
    }

    @PostMapping("/{generationId}/dlt-failures/replay")
    public DltReplayResponse replayDltFailure(
            @PathVariable UUID generationId,
            @RequestBody DltReplayRequest request
    ) {
        ProjectionGenerationDltFailureEntity failure = dltReplayService.replay(
                generationId,
                request.topic(),
                request.partition(),
                request.offset()
        );
        return new DltReplayResponse(
                failure.getId().getGenerationId(),
                failure.getId().getTopic(),
                failure.getId().getPartitionId(),
                failure.getId().getRecordOffset(),
                failure.getStatus(),
                failure.getResolvedAt()
        );
    }

    @GetMapping("/{generationId}/dlt-repairs")
    public List<DltRepairHistoryResponse> getDltRepairHistory(@PathVariable UUID generationId) {
        return dltRepairAuditService.findHistory(generationId).stream()
                .map(repair -> new DltRepairHistoryResponse(
                        repair.getRepairId(),
                        repair.getTopic(),
                        repair.getPartitionId(),
                        repair.getRecordOffset(),
                        repair.getReplacementRecordKey(),
                        repair.getReplacementRecordPayload(),
                        repair.getReason(),
                        repair.getRequestedBy(),
                        repair.getStatus(),
                        repair.getCreatedAt(),
                        repair.getCompletedAt(),
                        repair.getFailureMessage()
                ))
                .toList();
    }

    @PostMapping("/{generationId}/dlt-failures/repair")
    public ProjectionDltRepairService.RepairResult repairDltFailure(
            @PathVariable UUID generationId,
            @RequestBody DltRepairRequest request,
            Authentication authentication
    ) {
        return dltRepairService.repairAndReplay(
                generationId,
                request.topic(),
                request.partition(),
                request.offset(),
                request.replacementKey(),
                request.replacementPayload(),
                request.reason(),
                authentication.getName()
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

    private static DltFailureResponse toDltFailureResponse(ProjectionGenerationDltFailureEntity failure) {
        return new DltFailureResponse(
                failure.getId().getTopic(),
                failure.getId().getPartitionId(),
                failure.getId().getRecordOffset(),
                failure.getExceptionType(),
                failure.getExceptionMessage(),
                failure.getRecordKey(),
                failure.getRecordPayload(),
                failure.getRecordHeaders(),
                failure.getFirstSeenAt(),
                failure.getLastSeenAt()
        );
    }

    public record CreateGenerationResponse(UUID generationId, String status) {
    }

    public record GenerationStatusResponse(
            UUID generationId,
            String status,
            String healthStatus,
            String healthReason,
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

    public record DltReplayRequest(String topic, int partition, long offset) {
    }

    public record DltFailureResponse(
            String topic,
            Integer partition,
            Long offset,
            String exceptionType,
            String exceptionMessage,
            String recordKey,
            String recordPayload,
            String recordHeaders,
            Instant firstSeenAt,
            Instant lastSeenAt
    ) {
    }

    public record DltReplayResponse(
            UUID generationId,
            String topic,
            Integer partition,
            Long offset,
            String status,
            Instant resolvedAt
    ) {
    }
}
