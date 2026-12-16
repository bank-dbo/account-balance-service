package ru.arman.account.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.util.Map;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;
import java.time.Instant;
import java.util.UUID;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "projection_snapshot_request")
public class ProjectionSnapshotRequestEntity {
    @Id
    @Column(name = "request_id", nullable = false)
    private UUID requestId;

    @Column(name = "generation_id", nullable = false, unique = true)
    private UUID generationId;

    @Column(name = "scope", nullable = false, length = 30)
    private String scope;

    @Column(name = "reason", nullable = false, length = 30)
    private String reason;

    @Column(name = "status", nullable = false, length = 30)
    private String status;

    @Column(name = "requested_at", nullable = false)
    private Instant requestedAt;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "live_start_offsets", columnDefinition = "jsonb")
    private Map<Integer, Long> liveStartOffsets;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "snapshot_data_start_offsets", columnDefinition = "jsonb")
    private Map<Integer, Long> snapshotDataStartOffsets;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "snapshot_control_start_offsets", columnDefinition = "jsonb")
    private Map<Integer, Long> snapshotControlStartOffsets;

    @Column(name = "published_at")
    private Instant publishedAt;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "expires_at")
    private Instant expiresAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "failure_reason", columnDefinition = "TEXT")
    private String failureReason;

    @Column(name = "created_at", nullable = false, insertable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;
}
