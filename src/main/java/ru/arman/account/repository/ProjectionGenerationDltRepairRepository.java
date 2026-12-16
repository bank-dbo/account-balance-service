package ru.arman.account.repository;

import java.util.Optional;
import java.util.UUID;
import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.ProjectionGenerationDltRepairEntity;

public interface ProjectionGenerationDltRepairRepository
        extends JpaRepository<ProjectionGenerationDltRepairEntity, UUID> {
    Optional<ProjectionGenerationDltRepairEntity> findByRepairIdAndGenerationId(
            UUID repairId,
            UUID generationId
    );

    List<ProjectionGenerationDltRepairEntity> findAllByGenerationIdOrderByCreatedAtDesc(UUID generationId);
}
