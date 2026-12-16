package ru.arman.account.repository;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressEntity;
import ru.arman.account.entity.ProjectionGenerationPartitionProgressId;

public interface ProjectionGenerationPartitionProgressRepository extends JpaRepository<
        ProjectionGenerationPartitionProgressEntity, ProjectionGenerationPartitionProgressId> {

    @Query("select progress from ProjectionGenerationPartitionProgressEntity progress "
            + "where progress.id.generationId = :generationId and progress.id.topic = :topic")
    List<ProjectionGenerationPartitionProgressEntity> findAllByGenerationAndTopic(
            @Param("generationId") UUID generationId,
            @Param("topic") String topic
    );

    @Query("select count(progress) from ProjectionGenerationPartitionProgressEntity progress "
            + "where progress.id.generationId = :generationId and progress.id.topic = :topic")
    long countPartitions(
            @Param("generationId") UUID generationId,
            @Param("topic") String topic
    );

    @Modifying
    @Query(value = """
            UPDATE projection_generation_partition_progress
            SET next_offset_to_process = GREATEST(next_offset_to_process, :nextOffsetToProcess),
                updated_at = CURRENT_TIMESTAMP
            WHERE generation_id = :generationId
              AND topic = :topic
              AND partition_id = :partitionId
            """, nativeQuery = true)
    int advanceProgress(
            @Param("generationId") UUID generationId,
            @Param("topic") String topic,
            @Param("partitionId") int partitionId,
            @Param("nextOffsetToProcess") long nextOffsetToProcess
    );
}
