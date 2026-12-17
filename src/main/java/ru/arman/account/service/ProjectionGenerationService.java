package ru.arman.account.service;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Service
@RequiredArgsConstructor
public class ProjectionGenerationService {

    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final String ACTIVE = "ACTIVE";

    private static final String BUILDING = "BUILDING";
    private static final String SNAPSHOT_LOADING = "SNAPSHOT_LOADING";
    private static final String FAILED = "FAILED";
    private static final String CATCHING_UP = "CATCHING_UP";
    private static final String READY_TO_ACTIVATE = "READY_TO_ACTIVATE";

    private static final Set<String> ABORTABLE_STATUSES = Set.of(
            BUILDING,
            "SNAPSHOT_REQUESTED",
            SNAPSHOT_LOADING,
            "SNAPSHOT_VALIDATING",
            "SNAPSHOT_EXPIRED",
            CATCHING_UP,
            READY_TO_ACTIVATE
    );

    private final PostgresLockTimeoutConfigurer lockTimeoutConfigurer;
    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionReadinessService readinessService;
    private final ProjectionSnapshotRequestService snapshotRequestService;

    @Transactional
    public UUID createGeneration() {
        ProjectionControlEntity control = lockControl();

        if (control.getActiveGenerationId() == null) {
            throw new IllegalStateException("Active projection generation is not configured");
        }

        if (control.getBuildingGenerationId() != null) {
            throw new IllegalStateException("A projection generation is already being built");
        }

        ProjectionGenerationEntity active = generationRepository.findById(control.getActiveGenerationId())
                .orElseThrow(() -> new IllegalStateException("Active projection generation does not exist"));
        if (!ACTIVE.equals(active.getStatus())) {
            throw new IllegalStateException("Projection control does not reference an ACTIVE generation");
        }
        ProjectionGenerationEntity generation = new ProjectionGenerationEntity();
        generation.setGenerationId(UUID.randomUUID());
        generation.setStatus(BUILDING);

        generationRepository.saveAndFlush(generation);

        control.setBuildingGenerationId(generation.getGenerationId());
        controlRepository.save(control);
        snapshotRequestService.requestSnapshot(generation.getGenerationId(), "REBUILD");

        return generation.getGenerationId();
    }

    @Transactional
    public void markSnapshotLoading(UUID generationId) {
        ProjectionControlEntity control = lockControl();
        ProjectionGenerationEntity generation = requireBuildingGeneration(control, generationId);

        if (SNAPSHOT_LOADING.equals(generation.getStatus())) {
            return;
        }
        if (!"SNAPSHOT_REQUESTED".equals(generation.getStatus())) {
            throw new IllegalStateException(
                    "Cannot start snapshot loading from generation status " + generation.getStatus()
            );
        }

        generation.setStatus(SNAPSHOT_LOADING);
        generationRepository.save(generation);
    }

    @Transactional
    public void markSnapshotValidating(UUID generationId) {
        ProjectionControlEntity control = lockControl();
        ProjectionGenerationEntity generation = requireBuildingGeneration(control, generationId);
        if ("SNAPSHOT_VALIDATING".equals(generation.getStatus())) {
            return;
        }
        if (!SNAPSHOT_LOADING.equals(generation.getStatus())) {
            throw new IllegalStateException("Cannot validate snapshot from generation status " + generation.getStatus());
        }
        generation.setStatus("SNAPSHOT_VALIDATING");
        generationRepository.save(generation);
    }

    @Transactional
    public void markCatchingUp(UUID generationId) {
        ProjectionControlEntity control = lockControl();
        ProjectionGenerationEntity generation = requireBuildingGeneration(control, generationId);

        if (CATCHING_UP.equals(generation.getStatus())) {
            return;
        }
        if (!"SNAPSHOT_VALIDATING".equals(generation.getStatus())
                && !READY_TO_ACTIVATE.equals(generation.getStatus())) {
            throw new IllegalStateException("Cannot start or resume catch-up from generation status "
                    + generation.getStatus());
        }

        generation.setStatus(CATCHING_UP);
        generationRepository.save(generation);
    }

    @Transactional
    public void markReadyToActivate(UUID generationId) {
        ProjectionControlEntity control = lockControl();
        ProjectionGenerationEntity generation = requireBuildingGeneration(control, generationId);
        if (!CATCHING_UP.equals(generation.getStatus())) {
            throw new IllegalStateException("Cannot mark generation ready from status " + generation.getStatus());
        }
        readinessService.assertReady(generationId);
        generation.setStatus(READY_TO_ACTIVATE);
        generationRepository.save(generation);
    }

    @Transactional
    public void failGeneration(UUID generationId, String reason) {
        ProjectionControlEntity control = lockControl();
        ProjectionGenerationEntity generation = generationRepository.findById(generationId)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Projection generation not found: " + generationId
                ));

        if (!generationId.equals(control.getBuildingGenerationId())) {
            throw new IllegalStateException("Generation is not the current building generation");
        }

        if (!ABORTABLE_STATUSES.contains(generation.getStatus())) {
            throw new IllegalStateException(
                    "Cannot fail generation from status " + generation.getStatus()
            );
        }

        generation.setStatus(FAILED);
        generation.setLastError(normalizeReason(reason));
        control.setBuildingGenerationId(null);

        generationRepository.save(generation);
        controlRepository.save(control);
    }

    private ProjectionControlEntity lockControl() {
        lockTimeoutConfigurer.apply();
        return controlRepository.findByControlKeyForUpdate(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException(
                        "Projection control row is not initialized: " + CONTROL_KEY
                ));
    }

    private ProjectionGenerationEntity requireBuildingGeneration(
            ProjectionControlEntity control,
            UUID generationId
    ) {
        if (!generationId.equals(control.getBuildingGenerationId())) {
            throw new IllegalStateException("Generation is not the current building generation");
        }

        return generationRepository.findById(generationId)
                .orElseThrow(() -> new IllegalStateException(
                        "Building generation does not exist: " + generationId
                ));
    }

    private String normalizeReason(String reason) {
        if (reason == null || reason.isBlank()) {
            return "Generation build was aborted";
        }
        return reason.length() <= 4000 ? reason : reason.substring(0, 4000);
    }
}
