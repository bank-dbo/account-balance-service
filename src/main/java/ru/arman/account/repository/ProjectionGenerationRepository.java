package ru.arman.account.repository;

import java.util.Optional;
import java.util.UUID;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.ProjectionGenerationEntity;

public interface ProjectionGenerationRepository extends JpaRepository<ProjectionGenerationEntity, UUID> {
    Optional<ProjectionGenerationEntity> findFirstByStatus(String status);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select generation from ProjectionGenerationEntity generation where generation.generationId = :id")
    Optional<ProjectionGenerationEntity> findByIdForUpdate(@Param("id") UUID id);

    java.util.List<ProjectionGenerationEntity> findAllByStatusIn(java.util.Collection<String> statuses);
}
