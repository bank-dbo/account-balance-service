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
    private static final String LISTENER_ID = "account-state-updates-listener";

    private final AccountSyncStateRepository syncStateRepository;
    private final AccountKafkaOffsetInitializationService offsetInitializationService;
    private final KafkaListenerEndpointRegistry listenerRegistry;

    @Override
    public void run(ApplicationArguments args) {
        AccountSyncStateEntity syncState = syncStateRepository.findById(SYNC_NAME).orElse(null);

        if (syncState != null && "OFFSETS_INITIALIZING".equals(syncState.getStatus())) {
            offsetInitializationService.initializeOffsets();
            syncState = syncStateRepository.findById(SYNC_NAME).orElseThrow();
        }

        if (syncState == null) {
            log.warn(
                    "Account state bootstrap has not been completed: synchronization state '{}' was not found. "
                            + "Kafka listener remains stopped.",
                    SYNC_NAME
            );
            return;
        }

        if (!COMPLETED_STATUS.equalsIgnoreCase(syncState.getStatus())) {
            log.info(
                    "Account state bootstrap status is '{}'. Kafka listener remains stopped.",
                    syncState.getStatus()
            );
            return;
        }

        MessageListenerContainer listenerContainer =
                listenerRegistry.getListenerContainer(LISTENER_ID);

        if (listenerContainer == null) {
            throw new IllegalStateException(
                    "Kafka listener container '" + LISTENER_ID + "' was not registered"
            );
        }

        if (!listenerContainer.isRunning()) {
            listenerContainer.start();
            log.info("Account state Kafka listener started after completed bootstrap");
        }
    }
}
