package ru.arman.account.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import java.io.Serializable;
import java.math.BigDecimal;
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
@Table(name = "account_balances")
@IdClass(AccountBalanceEntity.AccountBalanceId.class)
public class AccountBalanceEntity {
    @Id
    @Column(name = "generation_id", nullable = false)
    private UUID generationId;

    @Id
    @Column(name = "account_id", nullable = false)
    private UUID accountId;

    @Column(name = "current_balance", nullable = false, precision = 19, scale = 4)
    private BigDecimal currentBalance;

    @Column(name = "available_balance", nullable = false, precision = 19, scale = 4)
    private BigDecimal availableBalance;

    @Column(name = "blocked_amount", nullable = false, precision = 19, scale = 4)
    private BigDecimal blockedAmount;

    @Column(name = "balance_version", nullable = false)
    private long balanceVersion;

    @Column(name = "abs_updated_at", nullable = false)
    private Instant absUpdatedAt;

    @Column(name = "updated_at", nullable = false, insertable = false, updatable = false)
    private Instant updatedAt;

    @Getter
    @Setter
    @NoArgsConstructor
    @AllArgsConstructor
    @EqualsAndHashCode
    public static class AccountBalanceId implements Serializable {
        private UUID generationId;
        private UUID accountId;
    }
}
