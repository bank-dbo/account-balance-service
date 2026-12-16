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
@Table(name = "projection_generation_dlt_repair")
public class ProjectionGenerationDltRepairEntity {
    @Id
    @Column(name = "repair_id", nullable = false)
    private UUID repairId;

    @Column(name = "generation_id", nullable = false)
    private UUID generationId;

    @Column(name = "topic", nullable = false, length = 249)
    private String topic;

    @Column(name = "partition_id", nullable = false)
    private Integer partitionId;

    @Column(name = "record_offset", nullable = false)
    private Long recordOffset;

    @Column(name = "replacement_record_key", columnDefinition = "TEXT")
    private String replacementRecordKey;

    @Column(name = "replacement_record_payload", nullable = false, columnDefinition = "TEXT")
    private String replacementRecordPayload;

    @Column(name = "reason", nullable = false, columnDefinition = "TEXT")
    private String reason;

    @Column(name = "requested_by", nullable = false, length = 200)
    private String requestedBy;

    @Column(name = "status", nullable = false, length = 20)
    private String status = "SUBMITTED";

    @Column(name = "created_at", nullable = false, insertable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "failure_message", columnDefinition = "TEXT")
    private String failureMessage;
}
