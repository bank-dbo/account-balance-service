package ru.arman.account.entity;

import jakarta.persistence.Column;
import jakarta.persistence.EmbeddedId;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "account_sync_partition_state")
public class AccountSyncPartitionStateEntity {
    @EmbeddedId
    private AccountSyncPartitionId id;

    @Column(name = "next_offset_exclusive", nullable = false)
    private Long nextOffsetExclusive;

    @Column(name = "offset_initialized", nullable = false)
    private boolean offsetInitialized;
}
