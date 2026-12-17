package ru.arman.account.config;

import java.util.concurrent.ThreadLocalRandom;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.BackOffExecution;

/**
 * Unlimited exponential backoff with bounded jitter for database connectivity failures.
 */
public class DatabaseConnectivityBackOff implements BackOff {

    private static final long INITIAL_INTERVAL_MILLIS = 5_000L;
    private static final long MAX_INTERVAL_MILLIS = 60_000L;
    private static final double MULTIPLIER = 2.0;
    private static final double JITTER_FACTOR = 0.20;

    @Override
    public BackOffExecution start() {
        return new BackOffExecution() {
            private long currentIntervalMillis = INITIAL_INTERVAL_MILLIS;

            @Override
            public long nextBackOff() {
                long minimumDelay = Math.max(
                        1L,
                        (long) (currentIntervalMillis * (1.0 - JITTER_FACTOR))
                );
                long maximumDelay = Math.min(
                        MAX_INTERVAL_MILLIS,
                        (long) (currentIntervalMillis * (1.0 + JITTER_FACTOR))
                );
                long delay = ThreadLocalRandom.current().nextLong(
                        minimumDelay,
                        maximumDelay + 1L
                );

                currentIntervalMillis = Math.min(
                        MAX_INTERVAL_MILLIS,
                        (long) (currentIntervalMillis * MULTIPLIER)
                );
                return delay;
            }
        };
    }
}
