package ru.arman.account.messaging.consumer;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.stereotype.Component;

@Component
public class ProjectionPartitionCheckpointGuard {
    private final ConcurrentMap<PartitionKey, PartitionState> states = new ConcurrentHashMap<>();

    public synchronized void initializeDltState(UUID generationId, String topic, int partition, boolean unresolvedDlt) {
        PartitionState state = state(generationId, topic, partition);
        state.unresolvedDlt.set(unresolvedDlt);
        state.processingFailed.set(false);
    }

    public void markProcessingFailed(UUID generationId, String topic, int partition) {
        state(generationId, topic, partition).processingFailed.set(true);
    }

    public void markProcessingSucceeded(UUID generationId, String topic, int partition) {
        state(generationId, topic, partition).processingFailed.set(false);
    }

    public synchronized void markDltUnresolved(UUID generationId, String topic, int partition) {
        PartitionState state = state(generationId, topic, partition);
        state.unresolvedDlt.set(true);
        // The listener has now recovered the failed source record to DLT. The
        // permanent DLT flag replaces the transient processing-failure flag.
        state.processingFailed.set(false);
    }

    public synchronized void setDltUnresolved(UUID generationId, String topic, int partition, boolean unresolved) {
        state(generationId, topic, partition).unresolvedDlt.set(unresolved);
    }

    public void markDltResolved(UUID generationId, String topic, int partition) {
        setDltUnresolved(generationId, topic, partition, false);
    }

    public void clearTransientFailures(UUID generationId) {
        states.forEach((key, state) -> {
            if (generationId.equals(key.generationId())) {
                state.processingFailed.set(false);
            }
        });
    }

    public boolean isSafeToCheckpoint(UUID generationId, String topic, int partition) {
        PartitionState state = states.get(new PartitionKey(generationId, topic, partition));
        return state != null
                && !state.processingFailed.get()
                && !state.unresolvedDlt.get();
    }

    public boolean isProcessingFailed(UUID generationId, String topic, int partition) {
        PartitionState state = states.get(new PartitionKey(generationId, topic, partition));
        return state != null && state.processingFailed.get();
    }

    private PartitionState state(UUID generationId, String topic, int partition) {
        if (generationId == null || topic == null || topic.isBlank() || partition < 0) {
            throw new IllegalArgumentException("Generation, topic and non-negative partition are required");
        }
        return states.computeIfAbsent(new PartitionKey(generationId, topic, partition), ignored -> new PartitionState());
    }

    private record PartitionKey(UUID generationId, String topic, int partition) {
    }

    private static final class PartitionState {
        private final AtomicBoolean processingFailed = new AtomicBoolean(false);
        private final AtomicBoolean unresolvedDlt = new AtomicBoolean(false);
    }
}
