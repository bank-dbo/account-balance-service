package ru.arman.account.messaging.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.UUID;
import java.util.function.Consumer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;
import ru.arman.account.messaging.event.AccountBalanceSnapshotEvent;
import ru.arman.account.messaging.event.AccountSnapshotEvent;
import ru.arman.account.messaging.event.AccountStateSnapshotEvent;
import ru.arman.account.messaging.event.AccountStateEvent;
import ru.arman.account.service.AccountProjectionService;
import ru.arman.account.service.ProjectionCutoverBarrierService;

@Slf4j
@Component
@RequiredArgsConstructor
public class AccountProjectionEventConsumer {
    private static final String ACCOUNT_SNAPSHOT = "ACCOUNT_SNAPSHOT";
    private static final String BALANCE_SNAPSHOT = "BALANCE_SNAPSHOT";
    private static final String CUTOVER_BARRIER = "CUTOVER_BARRIER";

    private final ObjectMapper objectMapper;
    private final AccountProjectionService projectionService;
    private final ProjectionCutoverBarrierService cutoverBarrierService;

    public void consume(UUID generationId, boolean building, ConsumerRecord<String, JsonNode> record) {
        if (generationId == null) {
            throw new IllegalArgumentException("Projection generation ID must not be null");
        }

        if (record.value() != null && CUTOVER_BARRIER.equals(record.value().path("eventType").asText())) {
            if (building) {
                cutoverBarrierService.processBarrier(generationId, record);
            } else {
                JsonNode barrier = record.value();
                if (!"ABS".equals(barrier.path("sourceSystem").asText())
                        || barrier.path("partition").asInt(-1) != record.partition()) {
                    throw new IllegalArgumentException("Invalid cutover barrier observed by active generation");
                }
                // The active generation does not register B's barrier, but it must advance its
                // stream position so the final A/B progress comparison uses the same Kafka records.
                projectionService.advanceControlEventProgress(
                        generationId, record.topic(), record.partition(), record.offset());
                log.debug("Cutover barrier observed by active generation {} and ignored: partition={}, offset={}",
                        generationId, record.partition(), record.offset());
            }
            return;
        }

        processPayload(generationId, record.value(), record);
        log.debug("Projection event consumed: topic={}, partition={}, offset={}, generation={}, building={}",
                record.topic(), record.partition(), record.offset(), generationId, building);
    }

    private void processPayload(UUID generationId, JsonNode payload, ConsumerRecord<String, JsonNode> record) {
        if (payload == null || !payload.isObject()) {
            throw new IllegalArgumentException("Account state event must be a JSON object");
        }

        String messageType = payload.path("messageType").asText();
        if ("ACCOUNT_STATE_SNAPSHOT".equals(messageType)) {
            AccountStateSnapshotEvent event = objectMapper.convertValue(payload, AccountStateSnapshotEvent.class);
            projectionService.applyAccountStateSnapshot(
                    event, generationId, record.topic(), record.partition(), record.offset());
            log.debug("Unified account state snapshot processed: requestId={}, snapshotId={}, eventId={}, accountId={}",
                    event.requestId(), event.snapshotId(), event.eventId(), event.accountId());
            return;
        }

        String eventType = payload.path("eventType").asText();

        switch (eventType) {
            case ACCOUNT_SNAPSHOT -> process(payload, AccountSnapshotEvent.class, event ->
                    projectionService.applyAccountSnapshot(
                            event, generationId, record.topic(), record.partition(), record.offset()));
            case BALANCE_SNAPSHOT -> process(payload, AccountBalanceSnapshotEvent.class, event ->
                    projectionService.applyBalanceSnapshot(
                            event, generationId, record.topic(), record.partition(), record.offset()));
            default -> throw new IllegalArgumentException("Unsupported account state event type: " + eventType);
        }
    }

    private <T extends AccountStateEvent> void process(
            JsonNode payload,
            Class<T> eventClass,
            Consumer<T> handler
    ) {
        T event = objectMapper.convertValue(payload, eventClass);
        handler.accept(event);

        log.debug("Account state event processed: eventId={}, accountId={}, eventType={}, version={}",
                event.eventId(), event.accountId(), event.getClass().getSimpleName(), event.version());
    }
}
