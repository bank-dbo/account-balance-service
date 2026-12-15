package ru.arman.account.service;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.repository.AccountSyncStateRepository;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Service
@RequiredArgsConstructor
public class ProjectionGenerationService {

    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final UUID INITIAL_GENERATION_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final String SNAPSHOT_EXPIRED = "SNAPSHOT_EXPIRED";
    private static final String ACTIVE = "ACTIVE";

    private static final String BUILDING = "BUILDING";
    private static final String SNAPSHOT_LOADING = "SNAPSHOT_LOADING";
    private static final String FAILED = "FAILED";
    private static final String CATCHING_UP = "CATCHING_UP";
    private static final String READY_TO_ACTIVATE = "READY_TO_ACTIVATE";

    private static final Set<String> ABORTABLE_STATUSES = Set.of(
            BUILDING,
            SNAPSHOT_LOADING,
            "SNAPSHOT_EXPIRED",
            "CATCHING_UP",
            "READY_TO_ACTIVATE"
    );

    private final ProjectionControlRepository controlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionReadinessService readinessService;
    private final AccountSyncStateRepository syncStateRepository;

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
        if (!canReplaceIncompleteInitialGeneration(active)) {
            AccountSyncStateEntity activeSync = syncStateRepository
                    .findBySyncNameAndGenerationId(CONTROL_KEY, active.getGenerationId())
                    .orElse(null);
            if (activeSync == null || !"COMPLETED".equals(activeSync.getStatus())) {
                throw new IllegalStateException("A new generation can be created only when the active projection "
                        + "is synchronized, or when the initial snapshot has expired");
            }
        }

        ProjectionGenerationEntity generation = new ProjectionGenerationEntity();
        generation.setGenerationId(UUID.randomUUID());
        generation.setStatus(BUILDING);

        generationRepository.saveAndFlush(generation);

        control.setBuildingGenerationId(generation.getGenerationId());
        controlRepository.save(control);

        return generation.getGenerationId();
    }

    @Transactional
    public void markSnapshotLoading(UUID generationId) {
        ProjectionControlEntity control = lockControl();
        ProjectionGenerationEntity generation = requireBuildingGeneration(control, generationId);

        if (SNAPSHOT_LOADING.equals(generation.getStatus())) {
            return;
        }
        if (!BUILDING.equals(generation.getStatus())) {
            throw new IllegalStateException(
                    "Cannot start snapshot loading from generation status " + generation.getStatus()
            );
        }

        generation.setStatus(SNAPSHOT_LOADING);
        generationRepository.save(generation);
    }

    @Transactional
    public void markCatchingUp(UUID generationId) {
        ProjectionControlEntity control = lockControl();
        ProjectionGenerationEntity generation = requireBuildingGeneration(control, generationId);

        if ("CATCHING_UP".equals(generation.getStatus())) {
            return;
        }
        if (!"SNAPSHOT_LOADING".equals(generation.getStatus())) {
            throw new IllegalStateException("Cannot start catch-up from generation status " + generation.getStatus());
        }

        generation.setStatus("CATCHING_UP");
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

    private boolean canReplaceIncompleteInitialGeneration(ProjectionGenerationEntity active) {
        if (!INITIAL_GENERATION_ID.equals(active.getGenerationId())
                || !ACTIVE.equals(active.getStatus()) || active.getActivatedAt() != null) {
            return false;
        }
        return syncStateRepository.findBySyncNameAndGenerationId(CONTROL_KEY, active.getGenerationId())
                .map(state -> SNAPSHOT_EXPIRED.equals(state.getStatus()))
                .orElse(false);
    }

    private ProjectionControlEntity lockControl() {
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
