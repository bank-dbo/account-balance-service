package ru.arman.account.messaging.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.UUID;
import java.util.function.Consumer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.messaging.event.AccountBalanceSnapshotEvent;
import ru.arman.account.messaging.event.AccountSnapshotEvent;
import ru.arman.account.messaging.event.AccountStateEvent;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.service.AccountProjectionService;

@Slf4j
@Component
@RequiredArgsConstructor
public class AccountProjectionEventConsumer {
    private static final String ACCOUNT_SNAPSHOT = "ACCOUNT_SNAPSHOT";
    private static final String BALANCE_SNAPSHOT = "BALANCE_SNAPSHOT";
    private static final String CUTOVER_BARRIER = "CUTOVER_BARRIER";
    private static final String CONTROL_KEY = "ACCOUNT_STATE";

    private final ObjectMapper objectMapper;
    private final AccountProjectionService projectionService;
    private final ProjectionControlRepository projectionControlRepository;
    private final ru.arman.account.service.ProjectionCutoverBarrierService cutoverBarrierService;

    @KafkaListener(
            id = "account-state-updates-listener",
            topics = "${app.kafka.topics.account-state-updates:account-state-updates}",
            autoStartup = "false"
    )
    public void consume(ConsumerRecord<String, JsonNode> record) {
        if (record.value() != null && CUTOVER_BARRIER.equals(record.value().path("eventType").asText())) {
            log.debug("Cutover barrier observed by active generation consumer and ignored: partition={}, offset={}",
                    record.partition(), record.offset());
            return;
        }
        processPayload(record.value(), null, record);
    }

    @KafkaListener(
            id = "account-state-building-listener",
            topics = "${app.kafka.topics.account-state-updates:account-state-updates}",
            groupId = "${app.kafka.consumer.building-group-id:account-balance-service-building}",
            autoStartup = "false"
    )
    public void consumeBuilding(ConsumerRecord<String, JsonNode> record) {
        UUID generationId = projectionControlRepository.findById(CONTROL_KEY)
                .map(ProjectionControlEntity::getBuildingGenerationId)
                .orElseThrow(() -> new IllegalStateException("Building projection generation is not configured"));
        if (generationId == null) {
            throw new IllegalStateException("Building projection generation is not configured");
        }

        if (record.value() != null && CUTOVER_BARRIER.equals(record.value().path("eventType").asText())) {
            cutoverBarrierService.processBarrier(generationId, record);
            return;
        }
        processPayload(record.value(), generationId, record);
        log.debug("Building projection event consumed: topic={}, partition={}, offset={}, generation={}",
                record.topic(), record.partition(), record.offset(), generationId);
    }

    private void processPayload(JsonNode payload, UUID generationId, ConsumerRecord<String, JsonNode> record) {
        if (payload == null || !payload.isObject()) {
            throw new IllegalArgumentException("Account state event must be a JSON object");
        }

        String eventType = payload.path("eventType").asText();

        switch (eventType) {
            case ACCOUNT_SNAPSHOT -> process(payload, AccountSnapshotEvent.class, event -> {
                if (generationId == null) {
                    projectionService.applyAccountSnapshot(
                            event, record.topic(), record.partition(), record.offset());
                } else {
                    projectionService.applyAccountSnapshot(
                            event, generationId, record.topic(), record.partition(), record.offset());
                }
            });
            case BALANCE_SNAPSHOT -> process(payload, AccountBalanceSnapshotEvent.class, event -> {
                if (generationId == null) {
                    projectionService.applyBalanceSnapshot(
                            event, record.topic(), record.partition(), record.offset());
                } else {
                    projectionService.applyBalanceSnapshot(
                            event, generationId, record.topic(), record.partition(), record.offset());
                }
            });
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
