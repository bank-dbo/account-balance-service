package ru.arman.account.repository;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ru.arman.account.entity.ProjectionSnapshotRequestEntity;

public interface ProjectionSnapshotRequestRepository
        extends JpaRepository<ProjectionSnapshotRequestEntity, UUID> {

    Optional<ProjectionSnapshotRequestEntity> findByGenerationId(UUID generationId);

    java.util.List<ProjectionSnapshotRequestEntity> findAllByStatusOrderByRequestedAtAsc(String status);

    java.util.List<ProjectionSnapshotRequestEntity> findAllByStatusIn(java.util.Collection<String> statuses);

    @Modifying(flushAutomatically = true, clearAutomatically = true)
    @Query("""
            update ProjectionSnapshotRequestEntity request
            set request.status = 'PENDING',
                request.publishedAt = null,
                request.failureReason = :reason,
                request.updatedAt = :updatedAt
            where request.requestId = :requestId
              and request.status = 'PUBLISHED'
              and request.publishedAt <= :publishedBefore
            """)
    int rescheduleUnacknowledgedPublishedRequest(
            @Param("requestId") UUID requestId,
            @Param("publishedBefore") Instant publishedBefore,
            @Param("updatedAt") Instant updatedAt,
            @Param("reason") String reason
    );
}
