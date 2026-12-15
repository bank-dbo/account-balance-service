package ru.arman.account.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.AccountSyncStateEntity;

public interface AccountSyncStateRepository extends JpaRepository<AccountSyncStateEntity, String> {
}
