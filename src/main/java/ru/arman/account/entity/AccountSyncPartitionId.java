package ru.arman.account.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;
import java.io.Serializable;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode
@Embeddable
public class AccountSyncPartitionId implements Serializable {
    @Column(name = "sync_name", nullable = false, length = 100)
    private String syncName;

    @Column(name = "generation_id", nullable = false)
    private UUID generationId;

    @Column(name = "topic", nullable = false, length = 249)
    private String topic;

    @Column(name = "partition_id", nullable = false)
    private Integer partitionId;
}
