package ru.arman.account.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.AccountSyncStateEntity;
import ru.arman.account.repository.AccountSyncStateRepository;

@Component
@RequiredArgsConstructor
@Slf4j
public class AccountSyncBootstrapCoordinator implements ApplicationRunner {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final String COMPLETED_STATUS = "COMPLETED";
    private static final String SNAPSHOT_LOADING_STATUS = "SNAPSHOT_LOADING";
    private static final String OFFSETS_INITIALIZING_STATUS = "OFFSETS_INITIALIZING";
    private static final String LISTENER_ID = "account-state-updates-listener";

    private final AccountSyncStateRepository syncStateRepository;
    private final AccountSnapshotBootstrapService snapshotBootstrapService;
    private final AccountSnapshotPageService snapshotPageService;
    private final AccountKafkaOffsetInitializationService offsetInitializationService;
    private final KafkaListenerEndpointRegistry listenerRegistry;

    @Override
    public void run(ApplicationArguments args) {
        try {
            runBootstrapLifecycle();
        } catch (RuntimeException exception) {
            log.error("Account state bootstrap did not complete. Kafka listener remains stopped.", exception);
        }
    }

    private void runBootstrapLifecycle() {
        AccountSyncStateEntity syncState = snapshotBootstrapService.beginOrResumeSnapshot();

        if (SNAPSHOT_LOADING_STATUS.equals(syncState.getStatus())) {
            snapshotPageService.loadAllPages();
            syncState = syncStateRepository.findById(SYNC_NAME).orElseThrow(
                    () -> new IllegalStateException("Account sync state disappeared after snapshot page loading"));
        }

        if (OFFSETS_INITIALIZING_STATUS.equals(syncState.getStatus())) {
            offsetInitializationService.initializeOffsets();
            syncState = syncStateRepository.findById(SYNC_NAME).orElseThrow(
                    () -> new IllegalStateException("Account sync state disappeared after Kafka offset initialization"));
        }

        if ("SNAPSHOT_EXPIRED".equals(syncState.getStatus())) {
            log.error("Account snapshot '{}' expired before bootstrap completed. "
                            + "Kafka listener remains stopped. A staged projection rebuild is required before retrying.",
                    syncState.getSnapshotId());
            return;
        }

        if (!COMPLETED_STATUS.equalsIgnoreCase(syncState.getStatus())) {
            log.warn("Account state bootstrap status is '{}'. Kafka listener remains stopped.", syncState.getStatus());
            return;
        }

        MessageListenerContainer listenerContainer = listenerRegistry.getListenerContainer(LISTENER_ID);
        if (listenerContainer == null) {
            throw new IllegalStateException("Kafka listener container '" + LISTENER_ID + "' was not registered");
        }

        if (!listenerContainer.isRunning()) {
            listenerContainer.start();
            log.info("Account state Kafka listener started after completed snapshot bootstrap");
        }
    }
}
