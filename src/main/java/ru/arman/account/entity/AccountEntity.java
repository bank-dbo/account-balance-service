package ru.arman.account.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "accounts")
public class AccountEntity {
    @Id
    @Column(name = "account_id", nullable = false)
    private UUID accountId;
    @Column(name = "customer_id", nullable = false)
    private UUID customerId;
    @Column(name = "account_number_masked", nullable = false, length = 32)
    private String accountNumberMasked;
    @Column(name = "account_type", nullable = false, length = 30)
    private String accountType;
    @Column(name = "currency", nullable = false, length = 3)
    private String currency;
    @Column(name = "status", nullable = false, length = 20)
    private String status;
    @Column(name = "opened_at")
    private Instant openedAt;
    @Column(name = "closed_at")
    private Instant closedAt;
    @Column(name = "account_version", nullable = false)
    private long accountVersion;
    @Column(name = "abs_updated_at", nullable = false)
    private Instant absUpdatedAt;
    @Column(name = "created_at", nullable = false, insertable = false, updatable = false)
    private Instant createdAt;
    @Column(name = "updated_at", nullable = false, insertable = false, updatable = false)
    private Instant updatedAt;

    protected AccountEntity() {}

    public UUID getAccountId() { return accountId; }
    public UUID getCustomerId() { return customerId; }
    public String getAccountNumberMasked() { return accountNumberMasked; }
    public String getAccountType() { return accountType; }
    public String getCurrency() { return currency; }
    public String getStatus() { return status; }
    public Instant getOpenedAt() { return openedAt; }
    public Instant getClosedAt() { return closedAt; }
    public long getAccountVersion() { return accountVersion; }
    public Instant getAbsUpdatedAt() { return absUpdatedAt; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getUpdatedAt() { return updatedAt; }
}
