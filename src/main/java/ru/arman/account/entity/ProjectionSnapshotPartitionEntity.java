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
@Table(name = "projection_snapshot_partition")
public class ProjectionSnapshotPartitionEntity {
    @EmbeddedId
    private ProjectionSnapshotPartitionId id;

    @Column(name = "start_offset", nullable = false)
    private Long startOffset;

    @Column(name = "end_offset_exclusive", nullable = false)
    private Long endOffsetExclusive;

    @Column(name = "expected_record_count", nullable = false)
    private Long expectedRecordCount;

    @Column(name = "expected_checksum", nullable = false, length = 64)
    private String expectedChecksum;

    @Column(name = "actual_record_count", nullable = false)
    private Long actualRecordCount;

    @Column(name = "actual_checksum", length = 64)
    private String actualChecksum;

    @Column(name = "validation_status", nullable = false, length = 30)
    private String validationStatus = "PENDING";

    @Column(name = "validated_at")
    private Instant validatedAt;

    @Column(name = "created_at", nullable = false, insertable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false, insertable = false, updatable = false)
    private Instant updatedAt;
}
