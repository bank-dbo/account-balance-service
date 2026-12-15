package ru.arman.account.service;

import java.math.BigDecimal;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.entity.AccountBalanceEntity;
import ru.arman.account.entity.AccountEntity;
import ru.arman.account.entity.ProcessedEventEntity;
import ru.arman.account.entity.ProcessedEventEntity.ProcessedEventId;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.messaging.event.AccountBalanceSnapshotEvent;
import ru.arman.account.messaging.event.AccountSnapshotEvent;
import ru.arman.account.repository.AccountBalanceRepository;
import ru.arman.account.repository.AccountRepository;
import ru.arman.account.repository.ProcessedEventRepository;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;

@Service
@RequiredArgsConstructor
public class AccountProjectionService {
    private static final String SOURCE_SYSTEM = "ABS";
    private static final String CONSUMER_NAME = "account-projection";
    private static final String CONTROL_KEY = "ACCOUNT_STATE";

    private final AccountRepository accountRepository;
    private final AccountBalanceRepository balanceRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ProjectionControlRepository projectionControlRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;

    @Transactional
    public void applyAccountSnapshot(AccountSnapshotEvent event) {
        applyAccountSnapshotInternal(event, activeGenerationId(), null);
    }

    @Transactional
    public void applyAccountSnapshot(AccountSnapshotEvent event, UUID generationId) {
        applyAccountSnapshotInternal(event, generationId, null);
    }

    @Transactional
    public void applyAccountSnapshot(
            AccountSnapshotEvent event, String topic, int partition, long offset) {
        applyAccountSnapshotInternal(event, activeGenerationId(), new KafkaPosition(topic, partition, offset));
    }

    @Transactional
    public void applyAccountSnapshot(
            AccountSnapshotEvent event, UUID generationId, String topic, int partition, long offset) {
        applyAccountSnapshotInternal(event, generationId, new KafkaPosition(topic, partition, offset));
    }

    private void applyAccountSnapshotInternal(
            AccountSnapshotEvent event, UUID generationId, KafkaPosition kafkaPosition) {
        validateAccountEvent(event);
        requireGenerationId(generationId);

        if (isAlreadyProcessed(event.eventId(), generationId)) {
            advanceProgress(generationId, kafkaPosition);
            return;
        }

        AccountEntity account = accountRepository.findByAccountIdAndGenerationIdForUpdate(
                        event.accountId(), generationId)
                .orElseGet(AccountEntity::new);

        if (account.getAccountId() == null || event.accountVersion() > account.getAccountVersion()) {
            account.setGenerationId(generationId);
            account.setAccountId(event.accountId());
            account.setCustomerId(event.customerId());
            account.setAccountNumberMasked(event.accountNumberMasked());
            account.setAccountType(event.accountType());
            account.setCurrency(event.currency());
            account.setStatus(event.status());
            account.setOpenedAt(event.openedAt());
            account.setClosedAt(event.closedAt());
            account.setAccountVersion(event.accountVersion());
            account.setAbsUpdatedAt(event.occurredAt());
            accountRepository.save(account);
        }

        markProcessed(event.eventId(), generationId);
        advanceProgress(generationId, kafkaPosition);
    }

    @Transactional
    public void applyBalanceSnapshot(AccountBalanceSnapshotEvent event) {
        applyBalanceSnapshotInternal(event, activeGenerationId(), null);
    }

    @Transactional
    public void applyBalanceSnapshot(AccountBalanceSnapshotEvent event, UUID generationId) {
        applyBalanceSnapshotInternal(event, generationId, null);
    }

    @Transactional
    public void applyBalanceSnapshot(
            AccountBalanceSnapshotEvent event, String topic, int partition, long offset) {
        applyBalanceSnapshotInternal(event, activeGenerationId(), new KafkaPosition(topic, partition, offset));
    }

    @Transactional
    public void applyBalanceSnapshot(
            AccountBalanceSnapshotEvent event, UUID generationId, String topic, int partition, long offset) {
        applyBalanceSnapshotInternal(event, generationId, new KafkaPosition(topic, partition, offset));
    }

    private void applyBalanceSnapshotInternal(
            AccountBalanceSnapshotEvent event, UUID generationId, KafkaPosition kafkaPosition) {
        validateBalanceEvent(event);
        requireGenerationId(generationId);

        if (isAlreadyProcessed(event.eventId(), generationId)) {
            advanceProgress(generationId, kafkaPosition);
            return;
        }

        accountRepository.findByAccountIdAndGenerationIdForUpdate(event.accountId(), generationId)
                .orElseThrow(() -> new IllegalStateException(
                        "Account projection is missing; balance event must be retried after account snapshot"));

        AccountBalanceEntity balance = balanceRepository.findByGenerationIdAndAccountId(generationId, event.accountId())
                .orElseGet(AccountBalanceEntity::new);

        if (balance.getAccountId() == null || event.balanceVersion() > balance.getBalanceVersion()) {
            balance.setGenerationId(generationId);
            balance.setAccountId(event.accountId());
            balance.setCurrentBalance(event.currentBalance());
            balance.setAvailableBalance(event.availableBalance());
            balance.setBlockedAmount(event.blockedAmount());
            balance.setBalanceVersion(event.balanceVersion());
            balance.setAbsUpdatedAt(event.occurredAt());
            balanceRepository.save(balance);
        }

        markProcessed(event.eventId(), generationId);
        advanceProgress(generationId, kafkaPosition);
    }

    @Transactional
    public void advanceControlEventProgress(UUID generationId, String topic, int partition, long offset) {
        requireGenerationId(generationId);
        advanceProgress(generationId, new KafkaPosition(topic, partition, offset));
    }

    private UUID activeGenerationId() {
        ProjectionControlEntity control = projectionControlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control record was not initialized"));
        if (control.getActiveGenerationId() == null) {
            throw new IllegalStateException("Active projection generation is not configured");
        }
        return control.getActiveGenerationId();
    }

    private void requireGenerationId(UUID generationId) {
        if (generationId == null) {
            throw new IllegalArgumentException("Projection generation ID must not be null");
        }
    }

    private boolean isAlreadyProcessed(UUID eventId, UUID generationId) {
        return processedEventRepository.existsById(
                new ProcessedEventId(generationId, eventId, CONSUMER_NAME));
    }

    private void markProcessed(UUID eventId, UUID generationId) {
        ProcessedEventEntity processedEvent = new ProcessedEventEntity();
        processedEvent.setGenerationId(generationId);
        processedEvent.setEventId(eventId);
        processedEvent.setConsumerName(CONSUMER_NAME);
        processedEventRepository.save(processedEvent);
    }

    private void advanceProgress(UUID generationId, KafkaPosition position) {
        if (position == null) {
            return;
        }

        int updated = progressRepository.advanceProgress(
                generationId,
                position.topic(),
                position.partition(),
                Math.addExact(position.offset(), 1)
        );
        if (updated != 1) {
            throw new IllegalStateException("Kafka partition progress was not initialized for generation "
                    + generationId + ", topic " + position.topic() + ", partition " + position.partition());
        }
    }

    private void validateAccountEvent(AccountSnapshotEvent event) {
        if (event == null || !"ACCOUNT_SNAPSHOT".equals(event.eventType()) || event.eventId() == null
                || event.accountId() == null || event.customerId() == null
                || !SOURCE_SYSTEM.equals(event.sourceSystem()) || isBlank(event.accountNumberMasked())
                || event.accountNumberMasked().length() > 32 || isBlank(event.accountType())
                || event.accountType().length() > 30 || isBlank(event.currency()) || event.currency().length() != 3
                || isBlank(event.status()) || event.status().length() > 20 || event.accountVersion() < 0
                || event.occurredAt() == null) {
            throw new IllegalArgumentException("Invalid ABS account snapshot event");
        }
    }

    private void validateBalanceEvent(AccountBalanceSnapshotEvent event) {
        if (event == null || !"BALANCE_SNAPSHOT".equals(event.eventType()) || event.eventId() == null
                || event.accountId() == null || !SOURCE_SYSTEM.equals(event.sourceSystem())
                || event.balanceVersion() < 0 || event.occurredAt() == null
                || !isValidAmount(event.currentBalance()) || !isValidAmount(event.availableBalance())
                || !isValidAmount(event.blockedAmount()) || event.blockedAmount().signum() < 0) {
            throw new IllegalArgumentException("Invalid ABS account balance snapshot event");
        }
    }

    private boolean isValidAmount(BigDecimal amount) {
        return amount != null && amount.precision() <= 19 && amount.scale() <= 4;
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private record KafkaPosition(String topic, int partition, long offset) {
        private KafkaPosition {
            if (topic == null || topic.isBlank() || partition < 0 || offset < 0) {
                throw new IllegalArgumentException("Invalid Kafka record position");
            }
        }
    }
}
