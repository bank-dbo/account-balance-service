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
@Table(name = "projection_generation")
public class ProjectionGenerationEntity {
    @Id
    @Column(name = "generation_id", nullable = false)
    private UUID generationId;

    @Column(name = "status", nullable = false, length = 30)
    private String status;

    @Column(name = "health_status", nullable = false, length = 20)
    private String healthStatus = "HEALTHY";

    @Column(name = "snapshot_id", length = 128)
    private String snapshotId;

    @Column(name = "snapshot_token", columnDefinition = "TEXT")
    private String snapshotToken;

    @Column(name = "snapshot_expires_at")
    private Instant snapshotExpiresAt;

    @Column(name = "snapshot_cursor", columnDefinition = "TEXT")
    private String snapshotCursor;

    @Column(name = "kafka_topic", length = 249)
    private String kafkaTopic;

    @Column(name = "created_at", nullable = false, insertable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "activated_at")
    private Instant activatedAt;

    @Column(name = "retired_at")
    private Instant retiredAt;

    @Column(name = "last_error", columnDefinition = "TEXT")
    private String lastError;
}
