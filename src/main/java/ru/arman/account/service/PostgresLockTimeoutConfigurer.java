package ru.arman.account.service;

import java.time.Duration;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Slf4j
@Component
public class PostgresLockTimeoutConfigurer {
    private final JdbcTemplate jdbcTemplate;
    private final Duration lockTimeout;

    public PostgresLockTimeoutConfigurer(
            JdbcTemplate jdbcTemplate,
            @Value("${app.database.lock-timeout:2s}") Duration lockTimeout
    ) {
        if (lockTimeout == null || lockTimeout.isZero() || lockTimeout.isNegative()) {
            throw new IllegalArgumentException("PostgreSQL lock timeout must be positive");
        }
        this.jdbcTemplate = jdbcTemplate;
        this.lockTimeout = lockTimeout;
    }

    public void apply() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("PostgreSQL lock timeout must be configured inside a transaction");
        }
        jdbcTemplate.queryForObject(
                "select set_config('lock_timeout', ?, true)",
                String.class,
                lockTimeout.toMillis() + "ms"
        );
    }
}
