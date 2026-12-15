package ru.arman.account.repository;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.ProjectionGenerationPartitionBarrierEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionBarrierId;

public interface ProjectionGenerationPartitionBarrierRepository extends JpaRepository<
        ProjectionGenerationPartitionBarrierEntity, ProjectionGenerationPartitionBarrierId> {
    List<ProjectionGenerationPartitionBarrierEntity> findAllByIdGenerationId(UUID generationId);
}
