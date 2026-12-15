package ru.arman.account.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import java.io.Serializable;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "processed_events")
@IdClass(ProcessedEventEntity.ProcessedEventId.class)
public class ProcessedEventEntity {
    @Id
    @Column(name = "event_id", nullable = false)
    private UUID eventId;
    @Id
    @Column(name = "consumer_name", nullable = false, length = 100)
    private String consumerName;
    @Column(name = "processed_at", nullable = false, insertable = false, updatable = false)
    private Instant processedAt;

    protected ProcessedEventEntity() {}

    public static class ProcessedEventId implements Serializable {
        private UUID eventId;
        private String consumerName;

        public ProcessedEventId() {}
        public ProcessedEventId(UUID eventId, String consumerName) {
            this.eventId = eventId;
            this.consumerName = consumerName;
        }
        public UUID getEventId() { return eventId; }
        public void setEventId(UUID eventId) { this.eventId = eventId; }
        public String getConsumerName() { return consumerName; }
        public void setConsumerName(String consumerName) { this.consumerName = consumerName; }

        @Override
        public boolean equals(Object other) {
            if (this == other) return true;
            if (!(other instanceof ProcessedEventId that)) return false;
            return java.util.Objects.equals(eventId, that.eventId)
                    && java.util.Objects.equals(consumerName, that.consumerName);
        }

        @Override
        public int hashCode() {
            return java.util.Objects.hash(eventId, consumerName);
        }
    }
}
