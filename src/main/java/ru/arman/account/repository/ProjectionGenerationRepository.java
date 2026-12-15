package ru.arman.account.repository;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.ProjectionGenerationEntity;

public interface ProjectionGenerationRepository extends JpaRepository<ProjectionGenerationEntity, UUID> {
    Optional<ProjectionGenerationEntity> findFirstByStatus(String status);

    java.util.List<ProjectionGenerationEntity> findAllByStatusIn(java.util.Collection<String> statuses);
}
