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
import ru.arman.account.messaging.event.AccountBalanceSnapshotEvent;
import ru.arman.account.messaging.event.AccountSnapshotEvent;
import ru.arman.account.repository.AccountBalanceRepository;
import ru.arman.account.repository.AccountRepository;
import ru.arman.account.repository.ProcessedEventRepository;

@Service
@RequiredArgsConstructor
public class AccountProjectionService {
    private static final String SOURCE_SYSTEM = "ABS";
    private static final String CONSUMER_NAME = "account-projection";

    private final AccountRepository accountRepository;
    private final AccountBalanceRepository balanceRepository;
    private final ProcessedEventRepository processedEventRepository;

    @Transactional
    public void applyAccountSnapshot(AccountSnapshotEvent event) {
        validateAccountEvent(event);
        if (isAlreadyProcessed(event.eventId())) {
            return;
        }

        AccountEntity account = accountRepository.findByIdForUpdate(event.accountId())
                .orElseGet(AccountEntity::new);

        if (account.getAccountId() == null || event.accountVersion() > account.getAccountVersion()) {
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

        markProcessed(event.eventId());
    }

    @Transactional
    public void applyBalanceSnapshot(AccountBalanceSnapshotEvent event) {
        validateBalanceEvent(event);
        if (isAlreadyProcessed(event.eventId())) {
            return;
        }

        accountRepository.findByIdForUpdate(event.accountId())
                .orElseThrow(() -> new IllegalStateException(
                        "Account projection is missing; balance event must be retried after account snapshot"));

        AccountBalanceEntity balance = balanceRepository.findById(event.accountId())
                .orElseGet(AccountBalanceEntity::new);

        if (balance.getAccountId() == null || event.balanceVersion() > balance.getBalanceVersion()) {
            balance.setAccountId(event.accountId());
            balance.setCurrentBalance(event.currentBalance());
            balance.setAvailableBalance(event.availableBalance());
            balance.setBlockedAmount(event.blockedAmount());
            balance.setBalanceVersion(event.balanceVersion());
            balance.setAbsUpdatedAt(event.occurredAt());
            balanceRepository.save(balance);
        }

        markProcessed(event.eventId());
    }

    private boolean isAlreadyProcessed(UUID eventId) {
        return processedEventRepository.existsById(new ProcessedEventId(eventId, CONSUMER_NAME));
    }

    private void markProcessed(UUID eventId) {
        ProcessedEventEntity processedEvent = new ProcessedEventEntity();
        processedEvent.setEventId(eventId);
        processedEvent.setConsumerName(CONSUMER_NAME);
        processedEventRepository.save(processedEvent);
    }

    private void validateAccountEvent(AccountSnapshotEvent event) {
        if (event == null || !"ACCOUNT_SNAPSHOT".equals(event.eventType()) || event.eventId() == null
                || event.accountId() == null || event.customerId() == null
                || !SOURCE_SYSTEM.equals(event.sourceSystem()) || isBlank(event.accountNumberMasked())
                || event.accountNumberMasked().length() > 32 || isBlank(event.accountType())
                || event.accountType().length() > 30 || isBlank(event.currency()) || event.currency().length() != 3
                || isBlank(event.status()) || event.status().length() > 20 || event.accountVersion() < 0 || event.occurredAt() == null) {
            throw new IllegalArgumentException("Invalid ABS account snapshot event");
        }
    }

    private void validateBalanceEvent(AccountBalanceSnapshotEvent event) {
        if (event == null || !"BALANCE_SNAPSHOT".equals(event.eventType()) || event.eventId() == null
                || event.accountId() == null || !SOURCE_SYSTEM.equals(event.sourceSystem()) || event.balanceVersion() < 0
                || event.occurredAt() == null || !isValidAmount(event.currentBalance())
                || !isValidAmount(event.availableBalance()) || !isValidAmount(event.blockedAmount())
                || event.blockedAmount().signum() < 0) {
            throw new IllegalArgumentException("Invalid ABS account balance snapshot event");
        }
    }

    private boolean isValidAmount(BigDecimal amount) {
        return amount != null && amount.precision() <= 19 && amount.scale() <= 4;
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
