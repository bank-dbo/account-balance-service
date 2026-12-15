package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.repository.AccountSyncStateRepository;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Component
@RequiredArgsConstructor
@Slf4j
public class AccountSyncBootstrapCoordinator implements ApplicationRunner {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String COMPLETED_STATUS = "COMPLETED";
    private static final String SNAPSHOT_LOADING_STATUS = "SNAPSHOT_LOADING";
    private static final String OFFSETS_INITIALIZING_STATUS = "OFFSETS_INITIALIZING";
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final String SNAPSHOT_EXPIRED_STATUS = "SNAPSHOT_EXPIRED";
    private static final UUID INITIAL_GENERATION_ID =
            UUID.fromString("00000000-0000-0000-0000-000000000001");

    private final AccountSyncStateRepository syncStateRepository;
    private final ProjectionControlRepository projectionControlRepository;
    private final AccountSnapshotBootstrapService snapshotBootstrapService;
    private final AccountSnapshotPageService snapshotPageService;
    private final AccountKafkaOffsetInitializationService offsetInitializationService;
    private final ProjectionGenerationService generationService;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationKafkaContainerManager containerManager;

    @Override
    public void run(ApplicationArguments args) {
        try {
            runBootstrapLifecycle();
        } catch (RuntimeException exception) {
            log.error("Account state bootstrap did not complete. Generation-bound Kafka containers remain stopped "
                    + "where required.", exception);
        }
    }

    private void runBootstrapLifecycle() {
        ProjectionControlEntity control = projectionControlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control record was not initialized"));
        UUID activeGenerationId = control.getActiveGenerationId();
        UUID buildingGenerationId = control.getBuildingGenerationId();

        if (activeGenerationId == null) {
            throw new IllegalStateException("Active projection generation is not configured");
        }

        String activeGroupId = containerManager.consumerGroupId(activeGenerationId);
        if (buildingGenerationId == null) {
            bootstrapGeneration(activeGenerationId, activeGroupId);
            AccountSyncStateEntity activeState = syncState(activeGenerationId);
            if (!COMPLETED_STATUS.equals(activeState.getStatus())) {
                log.warn("Active generation '{}' has sync status '{}'; Kafka container remains stopped",
                        activeGenerationId, activeState.getStatus());
                return;
            }
            containerManager.start(activeGenerationId, false);
            return;
        }

        AccountSyncStateEntity activeState = syncState(activeGenerationId);
        boolean replacingExpiredInitialSnapshot = isExpiredInitialSnapshot(activeGenerationId, activeState);
        if (!COMPLETED_STATUS.equals(activeState.getStatus()) && !replacingExpiredInitialSnapshot) {
            throw new IllegalStateException("Active projection generation is not fully synchronized; "
                    + "only an expired initial snapshot can be replaced while active data is unavailable");
        }

        if (COMPLETED_STATUS.equals(activeState.getStatus())) {
            containerManager.start(activeGenerationId, false);
        }

        startBuildingGeneration(buildingGenerationId);
    }

    public String startBuildingGeneration(UUID buildingGenerationId) {
        synchronized (containerManager) {
            return startBuildingGenerationLocked(buildingGenerationId);
        }
    }

    private String startBuildingGenerationLocked(UUID buildingGenerationId) {
        ProjectionControlEntity control = projectionControlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control record was not initialized"));
        UUID activeGenerationId = control.getActiveGenerationId();
        if (activeGenerationId == null || !buildingGenerationId.equals(control.getBuildingGenerationId())) {
            throw new IllegalStateException("Requested generation is not the current building generation");
        }

        AccountSyncStateEntity activeState = syncState(activeGenerationId);
        boolean replacingExpiredInitialSnapshot = isExpiredInitialSnapshot(activeGenerationId, activeState);
        if (!COMPLETED_STATUS.equals(activeState.getStatus()) && !replacingExpiredInitialSnapshot) {
            throw new IllegalStateException("Active projection generation is not fully synchronized");
        }
        if (COMPLETED_STATUS.equals(activeState.getStatus())) {
            containerManager.start(activeGenerationId, false);
        }

        String buildingGroupId = containerManager.consumerGroupId(buildingGenerationId);
        bootstrapGeneration(buildingGenerationId, buildingGroupId);

        AccountSyncStateEntity buildingState = syncState(buildingGenerationId);
        if (!COMPLETED_STATUS.equals(buildingState.getStatus())) {
            log.warn("Building generation '{}' has sync status '{}'; its Kafka container remains stopped",
                    buildingGenerationId, buildingState.getStatus());
            return buildingState.getStatus();
        }

        String generationStatus = generationRepository.findById(buildingGenerationId)
                .map(generation -> generation.getStatus())
                .orElseThrow(() -> new IllegalStateException(
                        "Projection generation was not found: " + buildingGenerationId));
        if ("SNAPSHOT_LOADING".equals(generationStatus)) {
            generationService.markCatchingUp(buildingGenerationId);
            generationStatus = "CATCHING_UP";
        } else if (!"CATCHING_UP".equals(generationStatus)
                && !"READY_TO_ACTIVATE".equals(generationStatus)) {
            throw new IllegalStateException("Cannot start building Kafka container for generation status "
                    + generationStatus);
        }

        containerManager.start(buildingGenerationId, true);
        log.info("Building generation '{}' is running with status '{}' and consumer group '{}'",
                buildingGenerationId, generationStatus, buildingGroupId);
        return generationStatus;
    }

    private void bootstrapGeneration(UUID generationId, String targetConsumerGroupId) {
        AccountSyncStateEntity syncState = snapshotBootstrapService.beginOrResumeSnapshot();
        if (!generationId.equals(syncState.getGenerationId())) {
            throw new IllegalStateException("Snapshot bootstrap selected an unexpected projection generation");
        }

        if (SNAPSHOT_LOADING_STATUS.equals(syncState.getStatus())) {
            snapshotPageService.loadAllPages(generationId);
            syncState = syncState(generationId);
        }

        if (OFFSETS_INITIALIZING_STATUS.equals(syncState.getStatus())) {
            offsetInitializationService.initializeOffsets(generationId, targetConsumerGroupId);
            syncState = syncState(generationId);
        }

        if ("SNAPSHOT_EXPIRED".equals(syncState.getStatus())) {
            log.error("Account snapshot '{}' for generation '{}' expired before bootstrap completed.",
                    syncState.getSnapshotId(), generationId);
            return;
        }

        if (!COMPLETED_STATUS.equals(syncState.getStatus())) {
            log.warn("Snapshot bootstrap status is '{}' for generation '{}'.",
                    syncState.getStatus(), generationId);
        }
    }

    private boolean isExpiredInitialSnapshot(UUID generationId, AccountSyncStateEntity state) {
        return INITIAL_GENERATION_ID.equals(generationId)
                && SNAPSHOT_EXPIRED_STATUS.equals(state.getStatus());
    }

    private AccountSyncStateEntity syncState(UUID generationId) {
        return syncStateRepository.findBySyncNameAndGenerationId(SYNC_NAME, generationId)
                .orElseThrow(() -> new IllegalStateException(
                        "Account sync state was not found for generation " + generationId));
    }
}
