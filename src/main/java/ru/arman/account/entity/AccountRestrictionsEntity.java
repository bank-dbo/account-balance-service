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
@Table(name = "account_restrictions")
@IdClass(AccountRestrictionsEntity.AccountRestrictionId.class)
public class AccountRestrictionsEntity {
    @Id
    @Column(name = "generation_id", nullable = false)
    private UUID generationId;

    @Id
    @Column(name = "account_id", nullable = false)
    private UUID accountId;

    @Id
    @Column(name = "restriction_id", nullable = false)
    private UUID restrictionId;

    @Column(name = "restriction_type", nullable = false, length = 50)
    private String restrictionType;

    @Column(name = "reason_code", nullable = false, length = 100)
    private String reasonCode;

    @Column(name = "description")
    private String description;

    @Column(name = "started_at", nullable = false)
    private Instant startedAt;

    @Getter
    @Setter
    @NoArgsConstructor
    @AllArgsConstructor
    @EqualsAndHashCode
    public static class AccountRestrictionId implements Serializable {
        private UUID generationId;
        private UUID accountId;
        private UUID restrictionId;
    }
}
