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
import ru.arman.account.dto.AccountRestrictionResponse;
import ru.arman.account.entity.AccountBalanceEntity;
import ru.arman.account.entity.AccountEntity;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.health.KafkaAvailabilityHealthIndicator;
import ru.arman.account.messaging.consumer.ProjectionGenerationKafkaContainerManager;
import ru.arman.account.repository.AccountBalanceRepository;
import ru.arman.account.repository.AccountRepository;
import ru.arman.account.repository.AccountRestrictionsRepository;
import ru.arman.account.repository.ProjectionSnapshotManifestRepository;
import ru.arman.account.repository.ProjectionSnapshotPartitionRepository;
import ru.arman.account.repository.ProjectionSnapshotRequestRepository;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Service
@RequiredArgsConstructor
public class AccountQueryService {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";

    private final AccountRepository accountRepository;
    private final AccountPointLookupService pointLookupService;
    private final AccountBalanceRepository balanceRepository;
    private final AccountRestrictionsRepository restrictionsRepository;
    private final ProjectionControlRepository projectionControlRepository;
    private final ProjectionGenerationRepository generationRepository;
    private final ProjectionSnapshotRequestRepository snapshotRequestRepository;
    private final ProjectionSnapshotManifestRepository snapshotManifestRepository;
    private final ProjectionSnapshotPartitionRepository snapshotPartitionRepository;
    private final KafkaAvailabilityHealthIndicator kafkaAvailabilityHealthIndicator;
    private final ProjectionLagMonitor projectionLagMonitor;
    private final ProjectionGenerationKafkaContainerManager liveContainerManager;

    @Transactional(readOnly = true)
    public List<AccountResponse> findAccounts(UUID customerId) {
        UUID generationId = activeGenerationId();
        List<AccountEntity> accounts = accountRepository
                .findAllByGenerationIdAndCustomerIdAndIsDeletedFalseOrderByCreatedAtDesc(generationId, customerId);
        if (accounts.isEmpty()) {
            return List.of();
        }
        var accountIds = accounts.stream().map(AccountEntity::getAccountId).toList();
        var restrictionsByAccountId = restrictionsRepository
                .findAllByGenerationIdAndAccountIdIn(generationId, accountIds)
                .stream()
                .collect(java.util.stream.Collectors.groupingBy(
                        ru.arman.account.entity.AccountRestrictionsEntity::getAccountId));
        return accounts.stream()
                .map(account -> toAccountResponseWithRestrictions(
                        account, restrictionsByAccountId.getOrDefault(account.getAccountId(), List.of())))
                .toList();
    }

    public AccountResponse findAccount(UUID accountId, UUID customerId) {
        return toAccountResponse(findOwnedAccount(accountId, customerId));
    }

    public List<AccountRestrictionResponse> findRestrictions(UUID accountId, UUID customerId) {
        AccountEntity account = findOwnedAccount(accountId, customerId);
        return restrictionsRepository.findAllByGenerationIdAndAccountId(
                        account.getGenerationId(), accountId)
                .stream()
                .map(restriction -> new AccountRestrictionResponse(
                        restriction.getRestrictionId(),
                        restriction.getRestrictionType(),
                        restriction.getReasonCode(),
                        restriction.getDescription(),
                        restriction.getStartedAt()))
                .toList();
    }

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
        kafkaAvailabilityHealthIndicator.assertAvailable();
        ProjectionControlEntity control = projectionControlRepository.findById(CONTROL_KEY)
                .orElseThrow(() -> new IllegalStateException("Projection control record was not initialized"));
        if (control.getActiveGenerationId() == null) {
            throw new IllegalStateException("Active projection generation is not configured");
        }
        projectionLagMonitor.assertMeasurementFresh(control.getActiveGenerationId());
        ProjectionGenerationEntity generation = generationRepository.findById(control.getActiveGenerationId())
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.SERVICE_UNAVAILABLE, "Active projection generation is missing"));
        if (!"ACTIVE".equals(generation.getStatus()) || !"HEALTHY".equals(generation.getHealthStatus())) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE, "Active account projection is degraded or unavailable");
        }
        if (!liveContainerManager.isRunning(control.getActiveGenerationId())) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "Active account projection consumer is not running; projection freshness cannot be guaranteed");
        }
        var request = snapshotRequestRepository.findByGenerationId(control.getActiveGenerationId()).orElse(null);
        boolean synchronizedProjection = request != null && "COMPLETED".equals(request.getStatus());
        if (synchronizedProjection) {
            var manifest = snapshotManifestRepository.findById(request.getRequestId()).orElse(null);
            if (manifest == null) {
                synchronizedProjection = false;
            } else {
                var partitions = snapshotPartitionRepository.findAllByIdRequestId(request.getRequestId());
                long validatedRecordCount = partitions.stream()
                        .map(partition -> partition.getActualRecordCount())
                        .reduce(0L, (left, right) -> Math.addExact(left, right));
                synchronizedProjection = partitions.size() == manifest.getPartitionCount()
                        && partitions.stream().allMatch(partition -> "VALID".equals(partition.getValidationStatus()))
                        && validatedRecordCount == manifest.getTotalAccounts();
            }
        }
        if (!synchronizedProjection) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE,
                    "Account projection is not available until the initial snapshot is fully validated");
        }
        return control.getActiveGenerationId();
    }

    private AccountEntity findOwnedAccount(UUID accountId, UUID customerId) {
        UUID generationId = activeGenerationId();
        var account = accountRepository.findByAccountIdAndGenerationIdAndCustomerIdAndIsDeletedFalse(
                accountId, generationId, customerId);
        if (account.isPresent()) {
            return account.get();
        }
        if (accountRepository.findByAccountIdAndGenerationId(accountId, generationId).isPresent()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Account not found");
        }

        pointLookupService.loadIfMissing(generationId, accountId, customerId);
        return accountRepository.findByAccountIdAndGenerationIdAndCustomerIdAndIsDeletedFalse(
                        accountId, generationId, customerId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Account not found"));
    }

    private AccountResponse toAccountResponse(AccountEntity account) {
        List<AccountRestrictionResponse> restrictions = restrictionsRepository
                .findAllByGenerationIdAndAccountId(account.getGenerationId(), account.getAccountId())
                .stream()
                .map(this::toRestrictionResponse)
                .toList();
        return toAccountResponseWithRestrictions(account, restrictions);
    }

    private AccountResponse toAccountResponseWithRestrictions(
            AccountEntity account, List<ru.arman.account.entity.AccountRestrictionsEntity> restrictions) {
        return toAccountResponseWithRestrictions(account, restrictions.stream().map(this::toRestrictionResponse).toList());
    }

    private AccountResponse toAccountResponseWithRestrictions(
            AccountEntity account, List<AccountRestrictionResponse> restrictions) {
        return new AccountResponse(account.getAccountId(), account.getAccountNumberMasked(),
                account.getAccountType(), account.getCurrency(), account.getStatus(), account.getOpenedAt(),
                account.getClosedAt(), account.getAccountVersion(), account.getAbsUpdatedAt(), restrictions);
    }

    private AccountRestrictionResponse toRestrictionResponse(
            ru.arman.account.entity.AccountRestrictionsEntity restriction) {
        return new AccountRestrictionResponse(
                restriction.getRestrictionId(),
                restriction.getRestrictionType(),
                restriction.getReasonCode(),
                restriction.getDescription(),
                restriction.getStartedAt());
    }
}
