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
@Table(name = "projection_generation_partition_barrier")
public class ProjectionGenerationPartitionBarrierEntity {
    @EmbeddedId
    private ProjectionGenerationPartitionBarrierId id;

    @Column(name = "barrier_id", nullable = false, length = 128)
    private String barrierId;

    @Column(name = "barrier_offset", nullable = false)
    private Long barrierOffset;

    @Column(name = "event_id", nullable = false, length = 128)
    private String eventId;

    @Column(name = "processed_at", nullable = false, insertable = false, updatable = false)
    private Instant processedAt;
}
