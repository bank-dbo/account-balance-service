package ru.arman.account.service;

import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.entity.ProjectionSnapshotRequestEntity;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.messaging.consumer.SnapshotControlKafkaContainerManager;
import ru.arman.account.messaging.consumer.SnapshotDataKafkaContainerManager;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.ProjectionSnapshotManifestRepository;
import ru.arman.account.repository.ProjectionSnapshotPartitionRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;

@Component
@RequiredArgsConstructor
@Slf4j
public class SnapshotConsumerCleanupMonitor {
    private static final String COMPLETED = "COMPLETED";
    private static final String FAILED = "FAILED";
    private static final String EXPIRED = "EXPIRED";
    private static final String VALID = "VALID";

    private final ProjectionSnapshotRequestRepository requestRepository;
    private final ProjectionSnapshotManifestRepository manifestRepository;
    private final ProjectionSnapshotPartitionRepository partitionRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final SnapshotControlKafkaContainerManager controlContainerManager;
    private final SnapshotDataKafkaContainerManager dataContainerManager;
    private final ProjectionGenerationKafkaContainerManager liveContainerManager;

    @Scheduled(fixedDelayString = "${app.kafka.snapshot-consumer-cleanup-interval:5000}")
    public void stopTerminalSnapshotConsumers() {
        for (ProjectionSnapshotRequestEntity request :
                requestRepository.findAllByStatusIn(List.of(COMPLETED, FAILED, EXPIRED))) {
            boolean terminal = FAILED.equals(request.getStatus())
                    || EXPIRED.equals(request.getStatus())
                    || isFullyValidated(request);
            if (terminal) {
                stopSnapshotConsumers(request.getGenerationId());
            }
        }

        // Manual aborts can fail a generation without changing its snapshot-request status.
        for (ProjectionGenerationEntity generation : generationRepository.findAllByStatusIn(List.of(FAILED))) {
            try {
                stopSnapshotConsumers(generation.getGenerationId());
                liveContainerManager.stop(generation.getGenerationId());
            } catch (RuntimeException exception) {
                log.warn("Failed to stop consumers for failed generation '{}'; cleanup will retry",
                        generation.getGenerationId(), exception);
            }
        }
    }

    private void stopSnapshotConsumers(java.util.UUID generationId) {
        try {
            controlContainerManager.stop(generationId);
            dataContainerManager.stop(generationId);
        } catch (RuntimeException exception) {
            log.warn("Failed to stop snapshot consumers for generation '{}'; cleanup will retry",
                    generationId, exception);
        }
    }

    private boolean isFullyValidated(ProjectionSnapshotRequestEntity request) {
        var manifest = manifestRepository.findById(request.getRequestId()).orElse(null);
        if (manifest == null) {
            return false;
        }
        var partitions = partitionRepository.findAllByIdRequestId(request.getRequestId());
        return partitions.size() == manifest.getPartitionCount()
                && partitions.stream().allMatch(partition -> VALID.equals(partition.getValidationStatus()));
    }
}
