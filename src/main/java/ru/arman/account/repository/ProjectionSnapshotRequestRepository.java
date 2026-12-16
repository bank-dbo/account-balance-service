package ru.arman.account.repository;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.ProjectionSnapshotRequestEntity;

public interface ProjectionSnapshotRequestRepository
        extends JpaRepository<ProjectionSnapshotRequestEntity, UUID> {

    Optional<ProjectionSnapshotRequestEntity> findByGenerationId(UUID generationId);

    java.util.List<ProjectionSnapshotRequestEntity> findAllByStatusOrderByRequestedAtAsc(String status);

    java.util.List<ProjectionSnapshotRequestEntity> findAllByStatusIn(java.util.Collection<String> statuses);
}
