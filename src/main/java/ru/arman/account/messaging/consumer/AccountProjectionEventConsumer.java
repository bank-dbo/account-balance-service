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
    private final ObjectMapper objectMapper;
    private final AccountProjectionService projectionService;

    @KafkaListener(topics = "${app.kafka.topics.account-updates:account-updates}")
    public void consumeAccountSnapshot(JsonNode payload) {
        AccountSnapshotEvent event = objectMapper.convertValue(payload, AccountSnapshotEvent.class);
        projectionService.applyAccountSnapshot(event);
        log.debug("Account snapshot processed: eventId={}, accountId={}, version={}",
                event.eventId(), event.accountId(), event.accountVersion());
    }

    @KafkaListener(topics = "${app.kafka.topics.account-balance-updates:account-balance-updates}")
    public void consumeBalanceSnapshot(JsonNode payload) {
        AccountBalanceSnapshotEvent event = objectMapper.convertValue(payload, AccountBalanceSnapshotEvent.class);
        projectionService.applyBalanceSnapshot(event);
        log.debug("Account balance snapshot processed: eventId={}, accountId={}, version={}",
                event.eventId(), event.accountId(), event.balanceVersion());
    }
}
