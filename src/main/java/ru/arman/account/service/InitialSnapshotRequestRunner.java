package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;

@Component
@RequiredArgsConstructor
public class InitialSnapshotRequestRunner implements ApplicationRunner {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";
    private static final UUID INITIAL_GENERATION_ID =
            UUID.fromString("00000000-0000-0000-0000-000000000001");

    private final ProjectionControlRepository controlRepository;
    private final ProjectionSnapshotRequestService requestService;
    private final ProjectionGenerationKafkaContainerManager containerManager;

    @Override
    public void run(ApplicationArguments args) {
        var control = controlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control row is missing"));
        if (INITIAL_GENERATION_ID.equals(control.getActiveGenerationId())) {
            requestService.requestSnapshot(INITIAL_GENERATION_ID, "INITIAL_SYNC");
            containerManager.start(INITIAL_GENERATION_ID, false);
        }
    }
}
