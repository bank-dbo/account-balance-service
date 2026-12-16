package ru.arman.account.service;

import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import ru.arman.account.dto.AccountBalanceResponse;
import ru.arman.account.dto.AccountResponse;
import ru.arman.account.entity.AccountBalanceEntity;
import ru.arman.account.entity.AccountEntity;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.repository.AccountBalanceRepository;
import ru.arman.account.repository.AccountRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;
import ru.arman.account.repository.ProjectionControlRepository;

@Service
@RequiredArgsConstructor
public class AccountQueryService {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";

    private final AccountRepository accountRepository;
    private final AccountBalanceRepository balanceRepository;
    private final ProjectionControlRepository projectionControlRepository;
    private final ProjectionSnapshotRequestRepository snapshotRequestRepository;

    @Transactional(readOnly = true)
    public List<AccountResponse> findAccounts(UUID customerId) {
        UUID generationId = activeGenerationId();
        return accountRepository.findAllByGenerationIdAndCustomerIdAndIsDeletedFalseOrderByCreatedAtDesc(generationId, customerId)
                .stream().map(this::toAccountResponse).toList();
    }

    @Transactional(readOnly = true)
    public AccountResponse findAccount(UUID accountId, UUID customerId) {
        return toAccountResponse(findOwnedAccount(accountId, customerId));
    }

    @Transactional(readOnly = true)
    public AccountBalanceResponse findBalance(UUID accountId, UUID customerId) {
        AccountEntity account = findOwnedAccount(accountId, customerId);
        AccountBalanceEntity balance = balanceRepository.findByGenerationIdAndAccountId(
                        account.getGenerationId(), accountId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Account balance not found"));
        return new AccountBalanceResponse(accountId, account.getCurrency(), balance.getCurrentBalance(),
                balance.getAvailableBalance(), balance.getBlockedAmount(), balance.getBalanceVersion(),
                balance.getAbsUpdatedAt(), "LOCAL_PROJECTION");
    }

    private UUID activeGenerationId() {
        ProjectionControlEntity control = projectionControlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control record was not initialized"));
        if (control.getActiveGenerationId() == null) {
            throw new IllegalStateException("Active projection generation is not configured");
        }
        boolean synchronizedProjection = snapshotRequestRepository
                .findByGenerationId(control.getActiveGenerationId())
                .map(request -> "COMPLETED".equals(request.getStatus()))
                .orElse(false);
        if (!synchronizedProjection) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Account projection is not available until its initial snapshot is complete");
        }
        return control.getActiveGenerationId();
    }

    private AccountEntity findOwnedAccount(UUID accountId, UUID customerId) {
        return accountRepository.findByAccountIdAndGenerationIdAndCustomerIdAndIsDeletedFalse(
                        accountId, activeGenerationId(), customerId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Account not found"));
    }

    private AccountResponse toAccountResponse(AccountEntity account) {
        return new AccountResponse(account.getAccountId(), account.getAccountNumberMasked(),
                account.getAccountType(), account.getCurrency(), account.getStatus(), account.getOpenedAt(),
                account.getClosedAt(), account.getAccountVersion(), account.getAbsUpdatedAt());
    }
}
