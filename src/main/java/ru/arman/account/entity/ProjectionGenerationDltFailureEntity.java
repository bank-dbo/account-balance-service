package ru.arman.account.entity;

import jakarta.persistence.Column;
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import java.io.Serializable;
import java.time.Instant;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "projection_generation_dlt_failure")
public class ProjectionGenerationDltFailureEntity {
    @EmbeddedId
    private DltFailureId id;

    @Column(name = "exception_type", nullable = false, length = 500)
    private String exceptionType;

    @Column(name = "exception_message", columnDefinition = "TEXT")
    private String exceptionMessage;

    @Column(name = "record_key", columnDefinition = "TEXT")
    private String recordKey;

    @Column(name = "record_payload", columnDefinition = "TEXT")
    private String recordPayload;

    @Column(name = "record_headers", columnDefinition = "TEXT")
    private String recordHeaders;

    @Column(name = "status", nullable = false, length = 20)
    private String status = "UNRESOLVED";

    @Column(name = "first_seen_at", nullable = false, insertable = false, updatable = false)
    private Instant firstSeenAt;

    @Column(name = "last_seen_at", nullable = false)
    private Instant lastSeenAt;

    @Column(name = "resolved_at")
    private Instant resolvedAt;

    @Column(name = "resolution_note", columnDefinition = "TEXT")
    private String resolutionNote;

    @Getter
    @Setter
    @NoArgsConstructor
    @AllArgsConstructor
    @EqualsAndHashCode
    @jakarta.persistence.Embeddable
    public static class DltFailureId implements Serializable {
        @Column(name = "generation_id", nullable = false)
        private UUID generationId;

        @Column(name = "topic", nullable = false, length = 249)
        private String topic;

        @Column(name = "partition_id", nullable = false)
        private Integer partitionId;

        @Column(name = "record_offset", nullable = false)
        private Long recordOffset;
    }
}
