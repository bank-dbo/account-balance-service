package ru.arman.account.service;

import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.messaging.consumer.SnapshotControlKafkaContainerManager;
import ru.arman.account.messaging.consumer.SnapshotDataKafkaContainerManager;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.ProjectionSnapshotManifestRepository;
import ru.arman.account.repository.ProjectionSnapshotPartitionRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;

@Slf4j
@Component
@RequiredArgsConstructor
public class SnapshotConsumerLifecycleMonitor {
    private final ProjectionSnapshotRequestRepository requestRepository;
    private final ProjectionSnapshotManifestRepository manifestRepository;
    private final ProjectionSnapshotPartitionRepository partitionRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationKafkaContainerManager liveContainerManager;
    private final SnapshotControlKafkaContainerManager controlContainerManager;
    private final SnapshotDataKafkaContainerManager dataContainerManager;

    @Scheduled(fixedDelayString = "${app.kafka.snapshot-consumer-cleanup-interval:5000}")
    public void stopCompletedOrTerminalSnapshotConsumers() {
        var requests = requestRepository.findAllByStatusIn(
                List.of("PENDING", "PUBLISHED", "STARTED", "COMPLETED", "FAILED", "EXPIRED"));
        for (var request : requests) {
            var generation = generationRepository.findById(request.getGenerationId()).orElse(null);
            boolean terminalGeneration = generation == null
                    || "FAILED".equals(generation.getStatus())
                    || "RETIRED".equals(generation.getStatus());
            boolean terminalRequest = "FAILED".equals(request.getStatus())
                    || "EXPIRED".equals(request.getStatus());
            if (terminalGeneration) {
                liveContainerManager.stop(request.getGenerationId());
            }
            if (terminalGeneration || terminalRequest || isSnapshotValidated(request)) {
                controlContainerManager.stop(request.getGenerationId());
                dataContainerManager.stop(request.getGenerationId());
                log.debug("Stopped projection/snapshot consumers for generation {} after snapshot lifecycle completion",
                        request.getGenerationId());
            }
        }
    }

    private boolean isSnapshotValidated(
            ru.arman.account.entity.ProjectionSnapshotRequestEntity request
    ) {
        if (!"COMPLETED".equals(request.getStatus())) {
            return false;
        }
        var manifest = manifestRepository.findById(request.getRequestId()).orElse(null);
        if (manifest == null) {
            return false;
        }
        var partitions = partitionRepository.findAllByIdRequestId(request.getRequestId());
        if (partitions.size() != manifest.getPartitionCount()
                || partitions.stream().anyMatch(partition -> !"VALID".equals(partition.getValidationStatus()))) {
            return false;
        }
        long validatedRecordCount = partitions.stream()
                .map(partition -> partition.getActualRecordCount())
                .reduce(0L, (left, right) -> Math.addExact(left, right));
        return validatedRecordCount == manifest.getTotalAccounts();
    }
}
