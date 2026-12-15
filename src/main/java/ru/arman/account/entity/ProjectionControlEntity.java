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
@Table(name = "projection_control")
public class ProjectionControlEntity {
    @Id
    @Column(name = "control_key", nullable = false, length = 100)
    private String controlKey;

    @Column(name = "active_generation_id")
    private UUID activeGenerationId;

    @Column(name = "building_generation_id")
    private UUID buildingGenerationId;

    @Column(name = "updated_at", nullable = false, insertable = false, updatable = false)
    private Instant updatedAt;
}
