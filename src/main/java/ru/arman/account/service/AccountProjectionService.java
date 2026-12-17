package ru.arman.account.service;

import java.math.BigDecimal;
import org.springframework.jdbc.core.JdbcTemplate;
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
import ru.arman.account.messaging.event.AccountRestrictionsSnapshotEvent;
import ru.arman.account.messaging.event.AccountStateSnapshotEvent;
import ru.arman.account.repository.AccountBalanceRepository;
import ru.arman.account.repository.AccountRepository;
import ru.arman.account.repository.AccountRestrictionsRepository;
import ru.arman.account.entity.AccountRestrictionsEntity;
import ru.arman.account.repository.ProcessedEventRepository;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationPartitionProgressRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;
import ru.arman.account.repository.ProjectionGenerationDltFailureRepository;

@Service
@RequiredArgsConstructor
public class AccountProjectionService {
    private static final String SOURCE_SYSTEM = "ABS";
    private static final String CONSUMER_NAME = "account-projection";
    private static final String CONTROL_KEY = "ACCOUNT_STATE";

    private final JdbcTemplate jdbcTemplate;
    private final PostgresLockTimeoutConfigurer lockTimeoutConfigurer;
    private final AccountRepository accountRepository;
    private final AccountBalanceRepository balanceRepository;
    private final AccountRestrictionsRepository restrictionsRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ProjectionControlRepository projectionControlRepository;
    private final ProjectionGenerationPartitionProgressRepository progressRepository;
    private final ProjectionSnapshotRequestRepository snapshotRequestRepository;
    private final ProjectionGenerationDltFailureRepository dltFailureRepository;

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
        lockTimeoutConfigurer.apply();
        validateAccountEvent(event);
        requireGenerationId(generationId);

        if (isAlreadyProcessed(event.eventId(), generationId)) {
            advanceProgress(generationId, kafkaPosition);
            return;
        }

        lockAccount(generationId, event.accountId());
        AccountEntity account = accountRepository.findByAccountIdAndGenerationIdForUpdate(
                        event.accountId(), generationId)
                .orElseGet(AccountEntity::new);

        rejectAccountResurrection(account, event.accountVersion(), event.deleted());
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
            account.setDeleted(event.deleted());
            account.setDeletedAt(event.deletedAt());
            account.setAccountVersion(event.accountVersion());
            account.setAbsUpdatedAt(event.occurredAt());
            accountRepository.save(account);
        } else if (event.accountVersion() == account.getAccountVersion()
                && !sameAccountSnapshotState(account, event)) {
            throw new IllegalStateException("Conflicting account payload for the same accountVersion");
        }

        if (account.isDeleted()) {
            balanceRepository.deleteByGenerationIdAndAccountId(generationId, event.accountId());
            restrictionsRepository.deleteAllByGenerationIdAndAccountId(generationId, event.accountId());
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
        lockTimeoutConfigurer.apply();
        validateBalanceEvent(event);
        requireGenerationId(generationId);

        if (isAlreadyProcessed(event.eventId(), generationId)) {
            advanceProgress(generationId, kafkaPosition);
            return;
        }

        lockAccount(generationId, event.accountId());
        AccountEntity account = accountRepository.findByAccountIdAndGenerationIdForUpdate(
                        event.accountId(), generationId)
                .orElseThrow(() -> new IllegalStateException(
                        "Account projection is missing; balance event must be retried after account snapshot"));

        if (account.isDeleted()) {
            markProcessed(event.eventId(), generationId);
            advanceProgress(generationId, kafkaPosition);
            return;
        }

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
        } else if (event.balanceVersion() == balance.getBalanceVersion()
                && (balance.getCurrentBalance().compareTo(event.currentBalance()) != 0
                || balance.getAvailableBalance().compareTo(event.availableBalance()) != 0
                || balance.getBlockedAmount().compareTo(event.blockedAmount()) != 0)) {
            throw new IllegalStateException("Conflicting balance payload for the same balanceVersion");
        }

        markProcessed(event.eventId(), generationId);
        advanceProgress(generationId, kafkaPosition);
    }

    @Transactional
    public void applyAccountRestrictionsSnapshot(
            AccountRestrictionsSnapshotEvent event,
            UUID generationId,
            String topic,
            int partition,
            long offset
    ) {
        lockTimeoutConfigurer.apply();
        validateRestrictionsEvent(event);
        requireGenerationId(generationId);
        KafkaPosition position = new KafkaPosition(topic, partition, offset);

        if (isAlreadyProcessed(event.eventId(), generationId)) {
            advanceProgress(generationId, position);
            return;
        }

        lockAccount(generationId, event.accountId());
        AccountEntity account = accountRepository.findByAccountIdAndGenerationIdForUpdate(
                        event.accountId(), generationId)
                .orElseThrow(() -> new IllegalStateException(
                        "Account projection is missing; restrictions event must be retried after account snapshot"));

        if (account.isDeleted()) {
            if (!event.restrictions().isEmpty()) {
                throw new IllegalArgumentException(
                        "ABS cannot publish active restrictions for a deleted account");
            }
            markProcessed(event.eventId(), generationId);
            advanceProgress(generationId, position);
            return;
        }

        if (event.restrictionsVersion() > account.getRestrictionsVersion()) {
            restrictionsRepository.deleteAllByGenerationIdAndAccountId(generationId, event.accountId());
            for (AccountRestrictionsSnapshotEvent.RestrictionData data : event.restrictions()) {
                AccountRestrictionsEntity restriction = new AccountRestrictionsEntity();
                restriction.setGenerationId(generationId);
                restriction.setAccountId(event.accountId());
                restriction.setRestrictionId(data.restrictionId());
                restriction.setRestrictionType(data.restrictionType());
                restriction.setReasonCode(data.reasonCode());
                restriction.setDescription(data.description());
                restriction.setStartedAt(data.startedAt());
                restrictionsRepository.save(restriction);
            }
            account.setRestrictionsVersion(event.restrictionsVersion());
            accountRepository.save(account);
        } else if (event.restrictionsVersion() == account.getRestrictionsVersion()
                && !sameRestrictionsSnapshot(
                        restrictionsRepository.findAllByGenerationIdAndAccountId(generationId, event.accountId()),
                        event.restrictions())) {
            throw new IllegalStateException(
                    "Conflicting restrictions payload for the same restrictionsVersion");
        }

        markProcessed(event.eventId(), generationId);
        advanceProgress(generationId, position);
    }

    private boolean sameRestrictionsSnapshot(
            java.util.List<AccountRestrictionsEntity> current,
            java.util.List<AccountRestrictionsSnapshotEvent.RestrictionData> incoming
    ) {
        if (current.size() != incoming.size()) {
            return false;
        }
        var currentById = current.stream().collect(java.util.stream.Collectors.toMap(
                AccountRestrictionsEntity::getRestrictionId, restriction -> restriction));
        for (var data : incoming) {
            AccountRestrictionsEntity stored = currentById.get(data.restrictionId());
            if (stored == null
                    || !java.util.Objects.equals(stored.getRestrictionType(), data.restrictionType())
                    || !java.util.Objects.equals(stored.getReasonCode(), data.reasonCode())
                    || !java.util.Objects.equals(stored.getDescription(), data.description())
                    || !java.util.Objects.equals(stored.getStartedAt(), data.startedAt())) {
                return false;
            }
        }
        return true;
    }

    private void validateRestrictionsEvent(AccountRestrictionsSnapshotEvent event) {
        if (event == null || !"ACCOUNT_RESTRICTIONS_SNAPSHOT".equals(event.eventType())
                || event.eventId() == null || event.accountId() == null
                || !SOURCE_SYSTEM.equals(event.sourceSystem()) || event.restrictionsVersion() < 0
                || event.restrictions() == null || event.occurredAt() == null) {
            throw new IllegalArgumentException("Invalid ABS account restrictions snapshot event");
        }
        java.util.Set<UUID> restrictionIds = new java.util.HashSet<>();
        for (var restriction : event.restrictions()) {
            if (restriction == null || restriction.restrictionId() == null
                    || !restrictionIds.add(restriction.restrictionId())
                    || isBlank(restriction.restrictionType()) || restriction.restrictionType().length() > 50
                    || isBlank(restriction.reasonCode()) || restriction.reasonCode().length() > 100
                    || restriction.startedAt() == null) {
                throw new IllegalArgumentException("Invalid restriction in ABS restrictions snapshot");
            }
        }
    }

    @Transactional
    public void applyAccountStateSnapshot(
            AccountStateSnapshotEvent event,
            UUID generationId,
            String topic,
            int partition,
            long offset
    ) {
        lockTimeoutConfigurer.apply();
        validateAccountStateSnapshot(event);
        requireGenerationId(generationId);
        KafkaPosition position = new KafkaPosition(topic, partition, offset);

        var snapshotRequest = snapshotRequestRepository.findById(event.requestId())
                .orElseThrow(() -> new IllegalArgumentException("Unknown snapshot request: " + event.requestId()));
        if (!generationId.equals(snapshotRequest.getGenerationId())) {
            // The shared snapshot topic may contain records from previous generations.
            // They are outside this generation's request and must not affect its projection.
            advanceProgress(generationId, position);
            return;
        }

        if (isAlreadyProcessed(event.eventId(), generationId)) {
            advanceProgress(generationId, position);
            return;
        }

        lockAccount(generationId, event.accountId());
        AccountEntity account = accountRepository.findByAccountIdAndGenerationIdForUpdate(
                        event.accountId(), generationId)
                .orElseGet(AccountEntity::new);
        boolean newAccountProjection = account.getAccountId() == null;

        rejectAccountResurrection(account, event.accountVersion(), event.account().deleted());
        if (account.getAccountId() == null || event.accountVersion() > account.getAccountVersion()) {
            account.setGenerationId(generationId);
            account.setAccountId(event.accountId());
            account.setCustomerId(event.account().customerId());
            account.setAccountNumberMasked(event.account().accountNumberMasked());
            account.setAccountType(event.account().accountType());
            account.setCurrency(event.account().currency());
            account.setStatus(event.account().status());
            account.setOpenedAt(event.account().openedAt());
            account.setClosedAt(event.account().closedAt());
            account.setDeleted(event.account().deleted());
            account.setDeletedAt(event.account().deletedAt());
            account.setAccountVersion(event.accountVersion());
            account.setAbsUpdatedAt(event.occurredAt());
            accountRepository.save(account);
        } else if (event.accountVersion() == account.getAccountVersion()
                && !sameAccountState(account, event)) {
            throw new IllegalStateException("Conflicting account payload for the same accountVersion");
        }

        if (account.isDeleted()) {
            balanceRepository.deleteByGenerationIdAndAccountId(generationId, event.accountId());
            restrictionsRepository.deleteAllByGenerationIdAndAccountId(generationId, event.accountId());
        } else {
            if (event.balance() != null) {
                AccountBalanceEntity balance = balanceRepository.findByGenerationIdAndAccountId(
                                generationId, event.accountId())
                        .orElseGet(AccountBalanceEntity::new);
                BigDecimal current = new BigDecimal(event.balance().currentBalance());
                BigDecimal available = new BigDecimal(event.balance().availableBalance());
                BigDecimal blocked = new BigDecimal(event.balance().blockedAmount());

                if (balance.getAccountId() == null || event.balanceVersion() > balance.getBalanceVersion()) {
                    balance.setGenerationId(generationId);
                    balance.setAccountId(event.accountId());
                    balance.setCurrentBalance(current);
                    balance.setAvailableBalance(available);
                    balance.setBlockedAmount(blocked);
                    balance.setBalanceVersion(event.balanceVersion());
                    balance.setAbsUpdatedAt(event.occurredAt());
                    balanceRepository.save(balance);
                } else if (event.balanceVersion() == balance.getBalanceVersion()
                        && (balance.getCurrentBalance().compareTo(current) != 0
                        || balance.getAvailableBalance().compareTo(available) != 0
                        || balance.getBlockedAmount().compareTo(blocked) != 0)) {
                    throw new IllegalStateException("Conflicting balance payload for the same balanceVersion");
                }
            }

            if (newAccountProjection || event.restrictionsVersion() > account.getRestrictionsVersion()) {
                replaceRestrictionsFromSnapshot(generationId, event.accountId(), event.restrictions());
                account.setRestrictionsVersion(event.restrictionsVersion());
                accountRepository.save(account);
            } else if (event.restrictionsVersion() == account.getRestrictionsVersion()
                    && !sameSnapshotRestrictions(
                            restrictionsRepository.findAllByGenerationIdAndAccountId(generationId, event.accountId()),
                            event.restrictions())) {
                throw new IllegalStateException(
                        "Conflicting restrictions payload for the same restrictionsVersion");
            }
        }

        markProcessed(event.eventId(), generationId);
        advanceProgress(generationId, position);
    }

    private void replaceRestrictionsFromSnapshot(
            UUID generationId,
            UUID accountId,
            java.util.List<AccountStateSnapshotEvent.RestrictionData> restrictions
    ) {
        restrictionsRepository.deleteAllByGenerationIdAndAccountId(generationId, accountId);
        for (var data : restrictions) {
            AccountRestrictionsEntity restriction = new AccountRestrictionsEntity();
            restriction.setGenerationId(generationId);
            restriction.setAccountId(accountId);
            restriction.setRestrictionId(data.restrictionId());
            restriction.setRestrictionType(data.restrictionType());
            restriction.setReasonCode(data.reasonCode());
            restriction.setDescription(data.description());
            restriction.setStartedAt(data.startedAt());
            restrictionsRepository.save(restriction);
        }
    }

    private boolean sameSnapshotRestrictions(
            java.util.List<AccountRestrictionsEntity> current,
            java.util.List<AccountStateSnapshotEvent.RestrictionData> incoming
    ) {
        if (current.size() != incoming.size()) {
            return false;
        }
        var currentById = current.stream().collect(java.util.stream.Collectors.toMap(
                AccountRestrictionsEntity::getRestrictionId, restriction -> restriction));
        for (var data : incoming) {
            AccountRestrictionsEntity stored = currentById.get(data.restrictionId());
            if (stored == null
                    || !java.util.Objects.equals(stored.getRestrictionType(), data.restrictionType())
                    || !java.util.Objects.equals(stored.getReasonCode(), data.reasonCode())
                    || !java.util.Objects.equals(stored.getDescription(), data.description())
                    || !java.util.Objects.equals(stored.getStartedAt(), data.startedAt())) {
                return false;
            }
        }
        return true;
    }

    private void rejectAccountResurrection(AccountEntity current, long incomingVersion, boolean incomingDeleted) {
        if (current.getAccountId() != null && current.isDeleted() && !incomingDeleted
                && incomingVersion > current.getAccountVersion()) {
            throw new IllegalArgumentException("ABS cannot resurrect a deleted accountId");
        }
    }

    private void validateAccountStateSnapshot(AccountStateSnapshotEvent event) {
        if (event == null || !"ACCOUNT_STATE_SNAPSHOT".equals(event.messageType())
                || event.schemaVersion() != 2 || event.requestId() == null || event.snapshotId() == null
                || event.eventId() == null || event.accountId() == null || !"ABS".equals(event.sourceSystem())
                || event.accountVersion() < 0 || event.balanceVersion() < 0 || event.restrictionsVersion() < 0
                || event.restrictions() == null || event.occurredAt() == null
                || event.account() == null || event.account().customerId() == null
                || isBlank(event.account().accountNumberMasked())
                || event.account().accountNumberMasked().length() > 32
                || isBlank(event.account().accountType()) || event.account().accountType().length() > 30
                || isBlank(event.account().currency()) || event.account().currency().length() != 3
                || isBlank(event.account().status()) || event.account().status().length() > 20
                || ("CLOSED".equals(event.account().status()) && event.account().closedAt() == null)
                || (event.account().deleted() != (event.account().deletedAt() != null))
                || (event.account().deleted() && event.balance() != null)
                || (event.account().deleted() && !event.restrictions().isEmpty())
                || (!event.account().deleted() && event.balance() == null)) {
            throw new IllegalArgumentException("Invalid ABS account state snapshot");
        }

        java.util.Set<UUID> restrictionIds = new java.util.HashSet<>();
        for (var restriction : event.restrictions()) {
            if (restriction == null || restriction.restrictionId() == null
                    || !restrictionIds.add(restriction.restrictionId())
                    || isBlank(restriction.restrictionType()) || restriction.restrictionType().length() > 50
                    || isBlank(restriction.reasonCode()) || restriction.reasonCode().length() > 100
                    || restriction.startedAt() == null) {
                throw new IllegalArgumentException("Invalid restriction in account state snapshot");
            }
        }

        if (event.balance() != null) {
            BigDecimal current = parseAmount(event.balance().currentBalance());
            BigDecimal available = parseAmount(event.balance().availableBalance());
            BigDecimal blocked = parseAmount(event.balance().blockedAmount());
            if (!isValidAmount(current) || !isValidAmount(available)
                    || !isValidAmount(blocked) || blocked.signum() < 0) {
                throw new IllegalArgumentException("Invalid monetary values in account state snapshot");
            }
        }
    }

    private BigDecimal parseAmount(String value) {
        if (value == null || !value.matches("-?(?:0|[1-9]\\d*)(?:\\.\\d{1,4})?")) {
            throw new IllegalArgumentException(
                    "Snapshot monetary value must be a plain decimal string with at most 4 decimals");
        }
        try {
            return new BigDecimal(value);
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("Snapshot monetary value is invalid", exception);
        }
    }

    private boolean sameAccountState(AccountEntity account, AccountStateSnapshotEvent event) {
        var data = event.account();
        return account.getCustomerId().equals(data.customerId())
                && account.getAccountNumberMasked().equals(data.accountNumberMasked())
                && account.getAccountType().equals(data.accountType())
                && account.getCurrency().equals(data.currency())
                && account.getStatus().equals(data.status())
                && java.util.Objects.equals(account.getOpenedAt(), data.openedAt())
                && java.util.Objects.equals(account.getClosedAt(), data.closedAt())
                && account.isDeleted() == data.deleted()
                && java.util.Objects.equals(account.getDeletedAt(), data.deletedAt());
    }

    @Transactional
    public void advanceControlEventProgress(UUID generationId, String topic, int partition, long offset) {
        lockTimeoutConfigurer.apply();
        requireGenerationId(generationId);
        advanceProgress(generationId, new KafkaPosition(topic, partition, offset));
    }

    private void lockAccount(UUID generationId, UUID accountId) {
        String lockKey = generationId + ":" + accountId;
        jdbcTemplate.execute((org.springframework.jdbc.core.ConnectionCallback<Void>) connection -> {
            try (var statement = connection.prepareStatement(
                    "select pg_advisory_xact_lock(hashtextextended(?, 0))")) {
                statement.setString(1, lockKey);
                statement.execute();
            }
            return null;
        });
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

        long nextOffsetToProcess = Math.addExact(position.offset(), 1);
        // A later successful record must not move the durable projection cursor
        // past an earlier record that is still waiting in DLT.
        var firstUnresolvedDlt = dltFailureRepository
                .findFirstByIdGenerationIdAndIdTopicAndIdPartitionIdAndStatusOrderByIdRecordOffsetAsc(
                        generationId, position.topic(), position.partition(), "UNRESOLVED");
        if (firstUnresolvedDlt.isPresent()) {
            nextOffsetToProcess = Math.min(
                    nextOffsetToProcess,
                    firstUnresolvedDlt.get().getId().getRecordOffset());
        }

        int updated = progressRepository.advanceProgress(
                generationId,
                position.topic(),
                position.partition(),
                nextOffsetToProcess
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
                || ("CLOSED".equals(event.status()) && event.closedAt() == null)
                || (event.deleted() != (event.deletedAt() != null)) || event.occurredAt() == null) {
            throw new IllegalArgumentException("Invalid ABS account snapshot event");
        }
    }

    private boolean sameAccountSnapshotState(AccountEntity account, AccountSnapshotEvent event) {
        return java.util.Objects.equals(account.getCustomerId(), event.customerId())
                && java.util.Objects.equals(account.getAccountNumberMasked(), event.accountNumberMasked())
                && java.util.Objects.equals(account.getAccountType(), event.accountType())
                && java.util.Objects.equals(account.getCurrency(), event.currency())
                && java.util.Objects.equals(account.getStatus(), event.status())
                && java.util.Objects.equals(account.getOpenedAt(), event.openedAt())
                && java.util.Objects.equals(account.getClosedAt(), event.closedAt())
                && account.isDeleted() == event.deleted()
                && java.util.Objects.equals(account.getDeletedAt(), event.deletedAt());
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
        return amount != null && amount.scale() <= 4
                && amount.precision() - amount.scale() <= 15;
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
