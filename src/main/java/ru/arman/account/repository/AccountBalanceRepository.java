package ru.arman.account.repository;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.AccountBalanceEntity;

public interface AccountBalanceRepository extends JpaRepository<AccountBalanceEntity, AccountBalanceEntity.AccountBalanceId> {
    Optional<AccountBalanceEntity> findByGenerationIdAndAccountId(UUID generationId, UUID accountId);

    void deleteByGenerationIdAndAccountId(UUID generationId, UUID accountId);
}
