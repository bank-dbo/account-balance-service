package ru.arman.account.service;

import java.time.Instant;
import java.util.List;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.repository.ProjectionGenerationRepository;
import ru.arman.account.repository.ProjectionSnapshotManifestRepository;
import ru.arman.account.repository.ProjectionSnapshotPartitionRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;

@Slf4j
@Component
@RequiredArgsConstructor
public class SnapshotRequestExpirationMonitor {
    private final ProjectionSnapshotRequestRepository requestRepository;
    private final ProjectionSnapshotManifestRepository manifestRepository;
    private final ProjectionSnapshotPartitionRepository partitionRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionGenerationService generationService;

    @Scheduled(fixedDelayString = "${app.kafka.snapshot-expiration-check-interval:30000}")
    @Transactional
    public void expireExpiredRequests() {
        Instant now = Instant.now();
        var requests = requestRepository.findAllByStatusIn(List.of("STARTED", "COMPLETED"));
        for (var request : requests) {
            if (request.getExpiresAt() == null || request.getExpiresAt().isAfter(now)) {
                continue;
            }

            var manifest = manifestRepository.findById(request.getRequestId()).orElse(null);
            if (manifest != null) {
                var partitions = partitionRepository.findAllByIdRequestId(request.getRequestId());
                boolean validated = partitions.size() == manifest.getPartitionCount()
                        && partitions.stream().allMatch(partition -> "VALID".equals(partition.getValidationStatus()));
                if (validated) {
                    continue;
                }
            }

            var generation = generationRepository.findById(request.getGenerationId()).orElse(null);
            if (generation == null || "FAILED".equals(generation.getStatus())
                    || "RETIRED".equals(generation.getStatus())) {
                continue;
            }

            String reason = "ABS snapshot expired before all partitions were validated";
            request.setStatus("EXPIRED");
            request.setFailureReason(reason);
            request.setUpdatedAt(now);
            requestRepository.save(request);

            if ("ACTIVE".equals(generation.getStatus())) {
                if (!"DEGRADED".equals(generation.getHealthStatus())
                        || generation.getHealthReason() == null
                        || generation.getHealthReason().startsWith("SNAPSHOT:")) {
                    generation.setHealthReason("SNAPSHOT: " + reason);
                }
                generation.setHealthStatus("DEGRADED");
                generation.setLastError(reason);
                generationRepository.save(generation);
            } else {
                generationService.failGeneration(generation.getGenerationId(), reason);
            }
            log.error("Snapshot request expired: requestId={}, generation={}",
                    request.getRequestId(), request.getGenerationId());
        }
    }
}
