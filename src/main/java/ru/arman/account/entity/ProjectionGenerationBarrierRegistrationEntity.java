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
@Table(name = "projection_generation_barrier_registration")
public class ProjectionGenerationBarrierRegistrationEntity {
    @EmbeddedId
    private ProjectionGenerationBarrierRegistrationId id;

    @Column(name = "snapshot_id", nullable = false, length = 128)
    private String snapshotId;

    @Column(name = "cutover_request_id", nullable = false, length = 128)
    private String cutoverRequestId;

    @Column(name = "barrier_id", nullable = false, length = 128)
    private String barrierId;

    @Column(name = "registered_at", nullable = false, insertable = false, updatable = false)
    private Instant registeredAt;
}
