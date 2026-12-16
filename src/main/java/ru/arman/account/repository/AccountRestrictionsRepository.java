package ru.arman.account.repository;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.AccountRestrictionsEntity;
import ru.arman.account.entity.AccountRestrictionsEntity.AccountRestrictionId;

public interface AccountRestrictionsRepository
        extends JpaRepository<AccountRestrictionsEntity, AccountRestrictionId> {
    List<AccountRestrictionsEntity> findAllByGenerationIdAndAccountId(
            UUID generationId, UUID accountId);

    List<AccountRestrictionsEntity> findAllByGenerationIdAndAccountIdIn(
            UUID generationId, List<UUID> accountIds);

    void deleteAllByGenerationIdAndAccountId(UUID generationId, UUID accountId);
}
