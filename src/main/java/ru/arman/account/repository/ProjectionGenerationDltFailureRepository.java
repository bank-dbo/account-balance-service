package ru.arman.account.repository;

import java.util.List;
import java.util.UUID;
import jakarta.persistence.LockModeType;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity;
import ru.arman.account.entity.ProjectionGenerationDltFailureEntity.DltFailureId;

public interface ProjectionGenerationDltFailureRepository
        extends JpaRepository<ProjectionGenerationDltFailureEntity, DltFailureId> {
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select failure from ProjectionGenerationDltFailureEntity failure where failure.id = :id")
    Optional<ProjectionGenerationDltFailureEntity> findByIdForUpdate(@Param("id") DltFailureId id);

    long countByIdGenerationIdAndStatus(UUID generationId, String status);

    List<ProjectionGenerationDltFailureEntity> findAllByIdGenerationIdAndStatus(
            UUID generationId,
            String status
    );

    @Query("""
            select count(failure)
            from ProjectionGenerationDltFailureEntity failure
            where failure.id.generationId = :generationId
              and failure.id.topic = :topic
              and failure.id.partitionId = :partitionId
              and failure.status = :status
              and failure.id.recordOffset < :recordOffset
            """)
    long countEarlierFailures(
            @Param("generationId") UUID generationId,
            @Param("topic") String topic,
            @Param("partitionId") Integer partitionId,
            @Param("status") String status,
            @Param("recordOffset") Long recordOffset
    );

    long countByIdGenerationIdAndIdTopicAndIdPartitionIdAndStatus(
            UUID generationId,
            String topic,
            Integer partitionId,
            String status
    );

    java.util.Optional<ProjectionGenerationDltFailureEntity>
    findFirstByIdGenerationIdAndIdTopicAndIdPartitionIdAndStatusOrderByIdRecordOffsetAsc(
            UUID generationId,
            String topic,
            Integer partitionId,
            String status
    );
}
