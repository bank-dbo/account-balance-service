package ru.arman.account.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "account_balances")
public class AccountBalanceEntity {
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

    protected AccountBalanceEntity() {}

    public UUID getAccountId() { return accountId; }
    public BigDecimal getCurrentBalance() { return currentBalance; }
    public BigDecimal getAvailableBalance() { return availableBalance; }
    public BigDecimal getBlockedAmount() { return blockedAmount; }
    public long getBalanceVersion() { return balanceVersion; }
    public Instant getAbsUpdatedAt() { return absUpdatedAt; }
    public Instant getUpdatedAt() { return updatedAt; }
}
