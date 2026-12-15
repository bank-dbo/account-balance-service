package ru.arman.account.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.AccountSyncPartitionId;
import ru.arman.account.entity.AccountSyncPartitionStateEntity;

public interface AccountSyncPartitionStateRepository
        extends JpaRepository<AccountSyncPartitionStateEntity, AccountSyncPartitionId> {
}
