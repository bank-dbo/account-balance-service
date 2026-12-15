package ru.arman.account.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "projection_generation_cutover_request")
public class ProjectionGenerationCutoverRequestEntity {
    @Id
    @Column(name = "generation_id", nullable = false)
    private UUID generationId;

    @Column(name = "snapshot_id", nullable = false, length = 128)
    private String snapshotId;

    @Column(name = "cutover_request_id", nullable = false, unique = true, length = 128)
    private String cutoverRequestId;

    @Column(name = "kafka_topic", nullable = false, length = 249)
    private String kafkaTopic;

    @Column(name = "status", nullable = false, length = 20)
    private String status;

    @Column(name = "barrier_id", length = 128)
    private String barrierId;

    @Column(name = "last_error", columnDefinition = "TEXT")
    private String lastError;

    @Column(name = "requested_at", nullable = false, insertable = false, updatable = false)
    private Instant requestedAt;

    @Column(name = "registered_at")
    private Instant registeredAt;

    @Column(name = "updated_at", nullable = false, insertable = false, updatable = false)
    private Instant updatedAt;
}
