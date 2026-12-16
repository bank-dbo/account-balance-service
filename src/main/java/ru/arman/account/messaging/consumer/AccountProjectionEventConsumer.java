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
import ru.arman.account.messaging.event.AccountStateEvent;
import ru.arman.account.messaging.event.AccountStateSnapshotEvent;
import ru.arman.account.service.AccountProjectionService;

@Slf4j
@Component
@RequiredArgsConstructor
public class AccountProjectionEventConsumer {
    private static final String ACCOUNT_SNAPSHOT = "ACCOUNT_SNAPSHOT";
    private static final String BALANCE_SNAPSHOT = "BALANCE_SNAPSHOT";

    private final ObjectMapper objectMapper;
    private final AccountProjectionService projectionService;

    public void consume(UUID generationId, boolean building, ConsumerRecord<String, JsonNode> record) {
        if (generationId == null) {
            throw new IllegalArgumentException("Projection generation ID must not be null");
        }
        JsonNode payload = record.value();
        if (payload == null || !payload.isObject()) {
            throw new IllegalArgumentException("Account state event must be a JSON object");
        }

        String accountId = payload.path("accountId").asText(null);
        if (record.key() == null || accountId == null || !accountId.equals(record.key())) {
            throw new IllegalArgumentException("Kafka record key must match accountId in the account-state event");
        }

        String messageType = payload.path("messageType").asText();
        if ("ACCOUNT_STATE_SNAPSHOT".equals(messageType)) {
            AccountStateSnapshotEvent event =
                    objectMapper.convertValue(payload, AccountStateSnapshotEvent.class);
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
            case BALANCE_SNAPSHOT -> {
                validateMonetaryStrings(payload);
                process(payload, AccountBalanceSnapshotEvent.class, event ->
                        projectionService.applyBalanceSnapshot(
                                event, generationId, record.topic(), record.partition(), record.offset()));
            }
            default -> throw new IllegalArgumentException("Unsupported account state event type: " + eventType);
        }

        log.debug("Projection event consumed: topic={}, partition={}, offset={}, generation={}, building={}",
                record.topic(), record.partition(), record.offset(), generationId, building);
    }

    private void validateMonetaryStrings(JsonNode payload) {
        for (String field : new String[]{"currentBalance", "availableBalance", "blockedAmount"}) {
            JsonNode amount = payload.get(field);
            if (amount == null || !amount.isTextual()
                    || !amount.asText().matches("-?(?:0|[1-9]\\d*)(?:\\.\\d{1,4})?")) {
                throw new IllegalArgumentException(
                        "Live balance field '" + field + "' must be a plain decimal string with at most 4 decimals");
            }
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
