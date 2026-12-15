package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.repository.AccountSyncStateRepository;
import ru.arman.account.repository.ProjectionControlRepository;

@Component
@RequiredArgsConstructor
@Slf4j
public class AccountSyncBootstrapCoordinator implements ApplicationRunner {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String COMPLETED_STATUS = "COMPLETED";
    private static final String SNAPSHOT_LOADING_STATUS = "SNAPSHOT_LOADING";
    private static final String OFFSETS_INITIALIZING_STATUS = "OFFSETS_INITIALIZING";
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final String ACTIVE_LISTENER_ID = "account-state-updates-listener";
    private static final String BUILDING_LISTENER_ID = "account-state-building-listener";

    private final AccountSyncStateRepository syncStateRepository;
    private final ProjectionControlRepository projectionControlRepository;
    private final AccountSnapshotBootstrapService snapshotBootstrapService;
    private final AccountSnapshotPageService snapshotPageService;
    private final AccountKafkaOffsetInitializationService offsetInitializationService;
    private final ProjectionGenerationService generationService;
    private final KafkaListenerEndpointRegistry listenerRegistry;

    @Value("${app.kafka.consumer.building-group-id:account-balance-service-building}")
    private String buildingConsumerGroupId;

    @Override
    public void run(ApplicationArguments args) {
        try {
            runBootstrapLifecycle();
        } catch (RuntimeException exception) {
            log.error("Account state bootstrap did not complete. Kafka listeners remain stopped where required.",
                    exception);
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

        if (buildingGenerationId == null) {
            bootstrapGeneration(activeGenerationId, null);
            AccountSyncStateEntity activeState = syncState(activeGenerationId);
            if (!COMPLETED_STATUS.equals(activeState.getStatus())) {
                log.warn("Active generation '{}' has sync status '{}'; Kafka listener remains stopped",
                        activeGenerationId, activeState.getStatus());
                return;
            }
            startListener(ACTIVE_LISTENER_ID);
            return;
        }

        AccountSyncStateEntity activeState = syncState(activeGenerationId);
        if (!COMPLETED_STATUS.equals(activeState.getStatus())) {
            throw new IllegalStateException("Active projection generation is not fully synchronized; "
                    + "cannot build another generation safely");
        }

        startListener(ACTIVE_LISTENER_ID);
        bootstrapGeneration(buildingGenerationId, buildingConsumerGroupId);

        AccountSyncStateEntity buildingState = syncState(buildingGenerationId);
        if (!COMPLETED_STATUS.equals(buildingState.getStatus())) {
            log.warn("Building generation '{}' has sync status '{}'; its Kafka listener remains stopped",
                    buildingGenerationId, buildingState.getStatus());
            return;
        }

        generationService.markCatchingUp(buildingGenerationId);
        startListener(BUILDING_LISTENER_ID);
        log.info("Building generation '{}' is catching up using consumer group '{}'",
                buildingGenerationId, buildingConsumerGroupId);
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
            if (targetConsumerGroupId == null) {
                offsetInitializationService.initializeOffsets(generationId);
            } else {
                offsetInitializationService.initializeOffsets(generationId, targetConsumerGroupId);
            }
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

    private AccountSyncStateEntity syncState(UUID generationId) {
        return syncStateRepository.findBySyncNameAndGenerationId(SYNC_NAME, generationId)
                .orElseThrow(() -> new IllegalStateException(
                        "Account sync state was not found for generation " + generationId));
    }

    private void startListener(String listenerId) {
        MessageListenerContainer listenerContainer = listenerRegistry.getListenerContainer(listenerId);
        if (listenerContainer == null) {
            throw new IllegalStateException("Kafka listener container '" + listenerId + "' was not registered");
        }
        if (!listenerContainer.isRunning()) {
            listenerContainer.start();
            log.info("Kafka listener '{}' started", listenerId);
        }
    }
}
