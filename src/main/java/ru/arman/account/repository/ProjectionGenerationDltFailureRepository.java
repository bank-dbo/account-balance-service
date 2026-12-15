package ru.arman.account.repository;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity.DltFailureId;

public interface ProjectionGenerationDltFailureRepository
        extends JpaRepository<ProjectionGenerationDltFailureEntity, DltFailureId> {
    long countByIdGenerationIdAndStatus(UUID generationId, String status);

    List<ProjectionGenerationDltFailureEntity> findAllByIdGenerationIdAndStatus(
            UUID generationId,
            String status
    );
}
