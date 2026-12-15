package ru.arman.account.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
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
@IdClass(AccountSyncStateEntity.AccountSyncStateId.class)
@Table(name = "account_sync_state")
public class AccountSyncStateEntity {
    @Id
    @Column(name = "sync_name", nullable = false, length = 100)
    private String syncName;

    @Id
    @Column(name = "generation_id", nullable = false)
    private UUID generationId;

    @Column(name = "status", nullable = false, length = 20)
    private String status;

    @Column(name = "last_sync_at")
    private Instant lastSyncAt;

    @Column(name = "last_event_at")
    private Instant lastEventAt;

    @Column(name = "cursor", columnDefinition = "TEXT")
    private String cursor;

    @Column(name = "kafka_topic", length = 249)
    private String kafkaTopic;

    @Column(name = "kafka_partition")
    private Integer kafkaPartition;

    @Column(name = "last_processed_offset")
    private Long lastProcessedOffset;

    @Column(name = "last_error")
    private String lastError;

    @Column(name = "snapshot_id", length = 128)
    private String snapshotId;

    @Column(name = "snapshot_token", columnDefinition = "TEXT")
    private String snapshotToken;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "snapshot_expires_at")
    private Instant snapshotExpiresAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "updated_at", nullable = false, insertable = false, updatable = false)
    private Instant updatedAt;

    @Getter
    @Setter
    @NoArgsConstructor
    @AllArgsConstructor
    @EqualsAndHashCode
    public static class AccountSyncStateId implements Serializable {
        private String syncName;
        private UUID generationId;
    }
}
