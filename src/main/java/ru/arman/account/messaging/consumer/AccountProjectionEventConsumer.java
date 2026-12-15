package ru.arman.account.messaging.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.arman.account.messaging.event.AccountBalanceSnapshotEvent;
import ru.arman.account.messaging.event.AccountSnapshotEvent;
import ru.arman.account.service.AccountProjectionService;

@Slf4j
@Component
@RequiredArgsConstructor
public class AccountProjectionEventConsumer {
    private static final String ACCOUNT_SNAPSHOT = "ACCOUNT_SNAPSHOT";
    private static final String BALANCE_SNAPSHOT = "BALANCE_SNAPSHOT";

    private final ObjectMapper objectMapper;
    private final AccountProjectionService projectionService;

    @KafkaListener(topics = "${app.kafka.topics.account-state-updates:account-state-updates}")
    public void consume(JsonNode payload) {
        String eventType = payload.path("eventType").asText();

        switch (eventType) {
            case ACCOUNT_SNAPSHOT -> {
                AccountSnapshotEvent event = objectMapper.convertValue(payload, AccountSnapshotEvent.class);
                projectionService.applyAccountSnapshot(event);
                log.debug("Account snapshot processed: eventId={}, accountId={}, version={}",
                        event.eventId(), event.accountId(), event.accountVersion());
            }
            case BALANCE_SNAPSHOT -> {
                AccountBalanceSnapshotEvent event = objectMapper.convertValue(payload, AccountBalanceSnapshotEvent.class);
                projectionService.applyBalanceSnapshot(event);
                log.debug("Account balance snapshot processed: eventId={}, accountId={}, version={}",
                        event.eventId(), event.accountId(), event.balanceVersion());
            }
            default -> throw new IllegalArgumentException("Unsupported account state event type: " + eventType);
        }
    }
}
