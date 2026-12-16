package ru.arman.account.controller;

import java.util.List;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import ru.arman.account.dto.AccountBalanceResponse;
import ru.arman.account.dto.AccountResponse;
import ru.arman.account.dto.AccountRestrictionResponse;
import ru.arman.account.service.AccountQueryService;
import ru.arman.security.CurrentCustomer;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/v1/accounts")
public class AccountController {
    private final AccountQueryService accountQueryService;
    private final CurrentCustomer currentCustomer;

    @GetMapping
    public List<AccountResponse> getAccounts(JwtAuthenticationToken authentication) {
        return accountQueryService.findAccounts(currentCustomer.customerId(authentication));
    }

    @GetMapping("/{accountId}")
    public AccountResponse getAccount(@PathVariable UUID accountId, JwtAuthenticationToken authentication) {
        return accountQueryService.findAccount(accountId, currentCustomer.customerId(authentication));
    }

    @GetMapping("/{accountId}/restrictions")
    public List<AccountRestrictionResponse> getRestrictions(
            @PathVariable UUID accountId, JwtAuthenticationToken authentication) {
        return accountQueryService.findRestrictions(accountId, currentCustomer.customerId(authentication));
    }

    @GetMapping("/{accountId}/balance")
    public AccountBalanceResponse getBalance(@PathVariable UUID accountId, JwtAuthenticationToken authentication) {
        return accountQueryService.findBalance(accountId, currentCustomer.customerId(authentication));
    }
}
