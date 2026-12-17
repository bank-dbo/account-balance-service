package ru.arman.account.entity;

import jakarta.persistence.Column;
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import java.time.Instant;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "projection_generation_partition_progress")
public class ProjectionGenerationPartitionProgressEntity {
    @EmbeddedId
    private ProjectionGenerationPartitionProgressId id;

    @Column(name = "next_offset_to_process", nullable = false)
    private Long nextOffsetToProcess;

    @Column(name = "topic_id", length = 64)
    private String topicId;

    @Column(name = "updated_at", nullable = false, insertable = false, updatable = false)
    private Instant updatedAt;
}
