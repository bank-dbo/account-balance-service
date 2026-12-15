package ru.arman.account.service;

import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import ru.arman.account.dto.AccountBalanceResponse;
import ru.arman.account.dto.AccountResponse;
import ru.arman.account.entity.AccountBalanceEntity;
import ru.arman.account.entity.AccountEntity;
import ru.arman.account.repository.AccountBalanceRepository;
import ru.arman.account.repository.AccountRepository;

@Service
public class AccountQueryService {
    private final AccountRepository accountRepository;
    private final AccountBalanceRepository balanceRepository;

    public AccountQueryService(AccountRepository accountRepository, AccountBalanceRepository balanceRepository) {
        this.accountRepository = accountRepository;
        this.balanceRepository = balanceRepository;
    }

    @Transactional(readOnly = true)
    public List<AccountResponse> findAccounts(UUID customerId) {
        return accountRepository.findAllByCustomerIdOrderByCreatedAtDesc(customerId)
                .stream().map(this::toAccountResponse).toList();
    }

    @Transactional(readOnly = true)
    public AccountResponse findAccount(UUID accountId, UUID customerId) {
        return toAccountResponse(findOwnedAccount(accountId, customerId));
    }

    @Transactional(readOnly = true)
    public AccountBalanceResponse findBalance(UUID accountId, UUID customerId) {
        AccountEntity account = findOwnedAccount(accountId, customerId);
        AccountBalanceEntity balance = balanceRepository.findByAccountId(accountId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Account balance not found"));
        return new AccountBalanceResponse(accountId, account.getCurrency(), balance.getCurrentBalance(),
                balance.getAvailableBalance(), balance.getBlockedAmount(), balance.getBalanceVersion(),
                balance.getAbsUpdatedAt(), "LOCAL_PROJECTION");
    }

    private AccountEntity findOwnedAccount(UUID accountId, UUID customerId) {
        return accountRepository.findByAccountIdAndCustomerId(accountId, customerId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Account not found"));
    }

    private AccountResponse toAccountResponse(AccountEntity account) {
        return new AccountResponse(account.getAccountId(), account.getAccountNumberMasked(),
                account.getAccountType(), account.getCurrency(), account.getStatus(), account.getOpenedAt(),
                account.getClosedAt(), account.getAccountVersion(), account.getAbsUpdatedAt());
    }
}
