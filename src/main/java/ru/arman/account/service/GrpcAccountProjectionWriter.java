package ru.arman.account.service;

import com.google.protobuf.Timestamp;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import ru.arman.account.entity.AccountBalanceEntity;
import ru.arman.account.entity.AccountEntity;
import ru.arman.account.entity.AccountRestrictionsEntity;
import ru.arman.account.entity.ProjectionControlEntity;
import ru.arman.account.entity.ProjectionGenerationEntity;
import ru.arman.account.grpc.GetAccountStateResponse;
import ru.arman.account.grpc.RestrictionSnapshot;
import ru.arman.account.repository.AccountBalanceRepository;
import ru.arman.account.repository.AccountRepository;
import ru.arman.account.repository.AccountRestrictionsRepository;
import ru.arman.account.repository.ProjectionControlRepository;
import ru.arman.account.repository.ProjectionGenerationRepository;

@Service
@RequiredArgsConstructor
public class GrpcAccountProjectionWriter {
    private static final String CONTROL_KEY = "ACCOUNT_STATE";

    private final JdbcTemplate jdbcTemplate;
    private final PostgresLockTimeoutConfigurer lockTimeoutConfigurer;
    private final AccountRepository accountRepository;
    private final AccountBalanceRepository balanceRepository;
    private final AccountRestrictionsRepository restrictionsRepository;
    private final ProjectionControlRepository projectionControlRepository;
    private final ProjectionGenerationRepository generationRepository;

    @Transactional
    public void persist(
            UUID generationId,
            UUID requestedAccountId,
            UUID requestedCustomerId,
            GetAccountStateResponse state
    ) {
        lockTimeoutConfigurer.apply();
        try {
                validate(state, requestedAccountId, requestedCustomerId);

            ProjectionControlEntity control = projectionControlRepository.findByControlKeyForShare(CONTROL_KEY)
                    .orElseThrow(() -> new ResponseStatusException(
                            HttpStatus.SERVICE_UNAVAILABLE, "Projection control is unavailable"));
            if (!generationId.equals(control.getActiveGenerationId())) {
                throw new ResponseStatusException(
                        HttpStatus.SERVICE_UNAVAILABLE, "Active projection changed during ABS account lookup");
            }

            ProjectionGenerationEntity generation = generationRepository.findById(generationId)
                    .orElseThrow(() -> new ResponseStatusException(
                            HttpStatus.SERVICE_UNAVAILABLE, "Active projection generation is missing"));
            if (!"ACTIVE".equals(generation.getStatus()) || !"HEALTHY".equals(generation.getHealthStatus())) {
                throw new ResponseStatusException(
                        HttpStatus.SERVICE_UNAVAILABLE, "Active account projection is degraded or unavailable");
            }

            lockAccount(generationId, requestedAccountId);
            AccountEntity account = accountRepository.findByAccountIdAndGenerationIdForUpdate(
                            requestedAccountId, generationId)
                    .orElseGet(AccountEntity::new);
            boolean newAccountProjection = account.getAccountId() == null;
            if (!newAccountProjection && !requestedCustomerId.equals(account.getCustomerId())) {
                throw new ResponseStatusException(
                        HttpStatus.BAD_GATEWAY, "ABS account ownership conflicts with the existing projection");
            }

            boolean incomingDeleted = state.getDeleted();
            long incomingAccountVersion = state.getAccountVersion();
            if (account.getAccountId() != null && account.isDeleted() && !incomingDeleted
                    && incomingAccountVersion > account.getAccountVersion()) {
                throw new ResponseStatusException(
                        HttpStatus.BAD_GATEWAY, "ABS attempted to resurrect a deleted accountId");
            }

            if (newAccountProjection || incomingAccountVersion > account.getAccountVersion()) {
                account.setGenerationId(generationId);
                account.setAccountId(requestedAccountId);
                account.setCustomerId(requestedCustomerId);
                account.setAccountNumberMasked(state.getAccountNumberMasked());
                account.setAccountType(state.getAccountType());
                account.setCurrency(state.getCurrency());
                account.setStatus(state.getStatus());
                account.setOpenedAt(toInstant(state.hasOpenedAt(), state.getOpenedAt()));
                account.setClosedAt(toInstant(state.hasClosedAt(), state.getClosedAt()));
                account.setDeleted(incomingDeleted);
                account.setDeletedAt(toInstant(state.hasDeletedAt(), state.getDeletedAt()));
                account.setAccountVersion(incomingAccountVersion);
                account.setAbsUpdatedAt(toInstant(true, state.getOccurredAt()));
            } else if (incomingAccountVersion == account.getAccountVersion()
                    && !sameAccountState(account, state)) {
                throw new ResponseStatusException(
                        HttpStatus.BAD_GATEWAY, "ABS returned conflicting account data for the same accountVersion");
            }

            accountRepository.saveAndFlush(account);

            // A stale tombstone must not be interpreted as a complete live state without a balance.
            if (incomingDeleted && !account.isDeleted()) {
                return;
            }

            if (account.isDeleted()) {
                balanceRepository.deleteByGenerationIdAndAccountId(generationId, requestedAccountId);
                restrictionsRepository.deleteAllByGenerationIdAndAccountId(generationId, requestedAccountId);
                return;
            }

            applyBalance(generationId, requestedAccountId, state);
            applyRestrictions(generationId, requestedAccountId, account, state, newAccountProjection);
                accountRepository.save(account);
        } catch (PessimisticLockingFailureException exception) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE,
                    "Account projection is busy; retry the request",
                    exception
            );
        }
    }

    private void applyBalance(UUID generationId, UUID accountId, GetAccountStateResponse state) {
        BigDecimal current = parseAmount(state.getBalance().getCurrentBalance());
        BigDecimal available = parseAmount(state.getBalance().getAvailableBalance());
        BigDecimal blocked = parseAmount(state.getBalance().getBlockedAmount());

        AccountBalanceEntity balance = balanceRepository.findByGenerationIdAndAccountId(generationId, accountId)
                .orElseGet(AccountBalanceEntity::new);
        if (balance.getAccountId() == null || state.getBalanceVersion() > balance.getBalanceVersion()) {
            balance.setGenerationId(generationId);
            balance.setAccountId(accountId);
            balance.setCurrentBalance(current);
            balance.setAvailableBalance(available);
            balance.setBlockedAmount(blocked);
            balance.setBalanceVersion(state.getBalanceVersion());
            balance.setAbsUpdatedAt(toInstant(true, state.getOccurredAt()));
            balanceRepository.save(balance);
        } else if (state.getBalanceVersion() == balance.getBalanceVersion()
                && (balance.getCurrentBalance().compareTo(current) != 0
                || balance.getAvailableBalance().compareTo(available) != 0
                || balance.getBlockedAmount().compareTo(blocked) != 0)) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_GATEWAY, "ABS returned conflicting balance data for the same balanceVersion");
        }
    }

    private void applyRestrictions(
            UUID generationId,
            UUID accountId,
            AccountEntity account,
            GetAccountStateResponse state,
            boolean newAccountProjection
    ) {
        List<RestrictionSnapshot> incoming = state.getRestrictionsList();
        if (newAccountProjection || state.getRestrictionsVersion() > account.getRestrictionsVersion()) {
            restrictionsRepository.deleteAllByGenerationIdAndAccountId(generationId, accountId);
            for (var data : incoming) {
                AccountRestrictionsEntity restriction = new AccountRestrictionsEntity();
                restriction.setGenerationId(generationId);
                restriction.setAccountId(accountId);
                restriction.setRestrictionId(UUID.fromString(data.getRestrictionId()));
                restriction.setRestrictionType(data.getRestrictionType());
                restriction.setReasonCode(data.getReasonCode());
                restriction.setDescription(data.getDescription());
                restriction.setStartedAt(toInstant(true, data.getStartedAt()));
                restrictionsRepository.save(restriction);
            }
            account.setRestrictionsVersion(state.getRestrictionsVersion());
        } else if (state.getRestrictionsVersion() == account.getRestrictionsVersion()
                && !sameRestrictions(
                        restrictionsRepository.findAllByGenerationIdAndAccountId(generationId, accountId),
                        incoming)) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_GATEWAY,
                    "ABS returned conflicting restrictions for the same restrictionsVersion");
        }
    }

    private boolean sameRestrictions(
            List<AccountRestrictionsEntity> current,
            List<RestrictionSnapshot> incoming
    ) {
        if (current.size() != incoming.size()) {
            return false;
        }
        var currentById = current.stream().collect(java.util.stream.Collectors.toMap(
                AccountRestrictionsEntity::getRestrictionId, restriction -> restriction));
        for (var data : incoming) {
            AccountRestrictionsEntity stored = currentById.get(UUID.fromString(data.getRestrictionId()));
            if (stored == null
                    || !Objects.equals(stored.getRestrictionType(), data.getRestrictionType())
                    || !Objects.equals(stored.getReasonCode(), data.getReasonCode())
                    || !Objects.equals(stored.getDescription(), data.getDescription())
                    || !Objects.equals(stored.getStartedAt(), toInstant(true, data.getStartedAt()))) {
                return false;
            }
        }
        return true;
    }

    private boolean sameAccountState(AccountEntity account, GetAccountStateResponse state) {
        return Objects.equals(account.getCustomerId(), UUID.fromString(state.getCustomerId()))
                && Objects.equals(account.getAccountNumberMasked(), state.getAccountNumberMasked())
                && Objects.equals(account.getAccountType(), state.getAccountType())
                && Objects.equals(account.getCurrency(), state.getCurrency())
                && Objects.equals(account.getStatus(), state.getStatus())
                && Objects.equals(account.getOpenedAt(), toInstant(state.hasOpenedAt(), state.getOpenedAt()))
                && Objects.equals(account.getClosedAt(), toInstant(state.hasClosedAt(), state.getClosedAt()))
                && account.isDeleted() == state.getDeleted()
                && Objects.equals(account.getDeletedAt(), toInstant(state.hasDeletedAt(), state.getDeletedAt()));
    }

    private void validate(GetAccountStateResponse state, UUID accountId, UUID customerId) {
        if (state == null || !"ABS".equals(state.getSourceSystem())
                || !accountId.toString().equals(state.getAccountId())
                || !customerId.toString().equals(state.getCustomerId())
                || state.getAccountVersion() < 0 || state.getBalanceVersion() < 0
                || state.getRestrictionsVersion() < 0 || !state.hasOccurredAt()
                || isBlank(state.getAccountNumberMasked()) || state.getAccountNumberMasked().length() > 32
                || isBlank(state.getAccountType()) || state.getAccountType().length() > 30
                || isBlank(state.getCurrency()) || state.getCurrency().length() != 3
                || isBlank(state.getStatus()) || state.getStatus().length() > 20
                || ("CLOSED".equals(state.getStatus()) && !state.hasClosedAt())
                || (state.getDeleted() != state.hasDeletedAt())
                || (state.getDeleted() && (state.hasBalance() || !state.getRestrictionsList().isEmpty()))
                || (!state.getDeleted() && !state.hasBalance())) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_GATEWAY, "ABS returned an invalid account state response");
        }

        Set<UUID> restrictionIds = new HashSet<>();
        for (var restriction : state.getRestrictionsList()) {
            UUID restrictionId;
            try {
                restrictionId = UUID.fromString(restriction.getRestrictionId());
            } catch (IllegalArgumentException exception) {
                throw new ResponseStatusException(
                        HttpStatus.BAD_GATEWAY, "ABS returned an invalid restriction ID", exception);
            }
            if (!restrictionIds.add(restrictionId)
                    || isBlank(restriction.getRestrictionType()) || restriction.getRestrictionType().length() > 50
                    || isBlank(restriction.getReasonCode()) || restriction.getReasonCode().length() > 100
                    || !restriction.hasStartedAt()) {
                throw new ResponseStatusException(
                        HttpStatus.BAD_GATEWAY, "ABS returned an invalid restriction");
            }
        }

        if (state.hasBalance()) {
            BigDecimal current = parseAmount(state.getBalance().getCurrentBalance());
            BigDecimal available = parseAmount(state.getBalance().getAvailableBalance());
            BigDecimal blocked = parseAmount(state.getBalance().getBlockedAmount());
            if (!isValidAmount(current) || !isValidAmount(available)
                    || !isValidAmount(blocked) || blocked.signum() < 0) {
                throw new ResponseStatusException(
                        HttpStatus.BAD_GATEWAY, "ABS returned invalid monetary values");
            }
        }
    }

    private BigDecimal parseAmount(String value) {
        if (value == null || !value.matches("-?(?:0|[1-9]\\d*)(?:\\.\\d{1,4})?")) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_GATEWAY, "ABS monetary values must be plain decimal strings");
        }
        return new BigDecimal(value);
    }

    private boolean isValidAmount(BigDecimal amount) {
        return amount != null && amount.scale() <= 4 && amount.precision() - amount.scale() <= 15;
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private Instant toInstant(boolean present, Timestamp timestamp) {
        if (!present) {
            return null;
        }
        if (timestamp == null
                || timestamp.getSeconds() < -62135596800L
                || timestamp.getSeconds() > 253402300799L
                || timestamp.getNanos() < 0
                || timestamp.getNanos() > 999999999) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_GATEWAY, "ABS returned an invalid timestamp");
        }
        try {
            return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
        } catch (java.time.DateTimeException | ArithmeticException exception) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_GATEWAY, "ABS returned an invalid timestamp", exception);
        }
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
}
