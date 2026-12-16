package ru.arman.account.repository;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.ProjectionSnapshotPartitionEntity;
import ru.arman.account.entity.ProjectionSnapshotPartitionId;

public interface ProjectionSnapshotPartitionRepository
        extends JpaRepository<ProjectionSnapshotPartitionEntity, ProjectionSnapshotPartitionId> {

    List<ProjectionSnapshotPartitionEntity> findAllByIdRequestId(UUID requestId);
}
