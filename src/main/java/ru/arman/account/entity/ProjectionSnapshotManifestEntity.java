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
@Table(name = "projection_snapshot_manifest")
public class ProjectionSnapshotManifestEntity {
    @Id
    @Column(name = "request_id", nullable = false)
    private UUID requestId;

    @Column(name = "snapshot_id", nullable = false, unique = true)
    private UUID snapshotId;

    @Column(name = "data_topic", nullable = false, length = 249)
    private String dataTopic;

    @Column(name = "total_accounts", nullable = false)
    private Long totalAccounts;

    @Column(name = "partition_count", nullable = false)
    private Integer partitionCount;

    @Column(name = "checksum_algorithm", nullable = false, length = 30)
    private String checksumAlgorithm;

    @Column(name = "completed_at", nullable = false)
    private Instant completedAt;

    @Column(name = "expires_at", nullable = false)
    private Instant expiresAt;

    @Column(name = "created_at", nullable = false, insertable = false, updatable = false)
    private Instant createdAt;
}
