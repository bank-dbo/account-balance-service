package ru.arman.account.repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.ProjectionGenerationBarrierRegistrationEntity;
import ru.arman.account.entity.ProjectionGenerationBarrierRegistrationId;

public interface ProjectionGenerationBarrierRegistrationRepository extends JpaRepository<
        ProjectionGenerationBarrierRegistrationEntity, ProjectionGenerationBarrierRegistrationId> {
    List<ProjectionGenerationBarrierRegistrationEntity> findAllByIdGenerationId(UUID generationId);

    Optional<ProjectionGenerationBarrierRegistrationEntity> findByIdGenerationIdAndIdTopicAndIdPartitionId(
            UUID generationId, String topic, Integer partitionId);
}
