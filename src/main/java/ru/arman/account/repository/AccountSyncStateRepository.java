package ru.arman.account.repository;

import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.AccountSyncStateEntity;

public interface AccountSyncStateRepository extends JpaRepository<
        AccountSyncStateEntity, AccountSyncStateEntity.AccountSyncStateId> {

    Optional<AccountSyncStateEntity> findBySyncNameAndGenerationId(String syncName, UUID generationId);

    Optional<AccountSyncStateEntity> findTopBySyncNameOrderByStartedAtDesc(String syncName);
}
