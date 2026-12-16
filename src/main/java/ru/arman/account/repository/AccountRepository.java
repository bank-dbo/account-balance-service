package ru.arman.account.repository;

import jakarta.persistence.LockModeType;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ru.arman.account.entity.AccountEntity;

public interface AccountRepository extends JpaRepository<AccountEntity, AccountEntity.AccountId> {
    List<AccountEntity> findAllByGenerationIdAndCustomerIdAndIsDeletedFalseOrderByCreatedAtDesc(UUID generationId, UUID customerId);

    Optional<AccountEntity> findByAccountIdAndGenerationId(UUID accountId, UUID generationId);

    Optional<AccountEntity> findByAccountIdAndGenerationIdAndCustomerId(
            UUID accountId, UUID generationId, UUID customerId);

    Optional<AccountEntity> findByAccountIdAndGenerationIdAndCustomerIdAndIsDeletedFalse(
            UUID accountId, UUID generationId, UUID customerId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select account from AccountEntity account where account.accountId = :accountId "
            + "and account.generationId = :generationId")
    Optional<AccountEntity> findByAccountIdAndGenerationIdForUpdate(
            @Param("accountId") UUID accountId,
            @Param("generationId") UUID generationId);
}
