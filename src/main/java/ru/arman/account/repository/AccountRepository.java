package ru.arman.account.repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.AccountEntity;

public interface AccountRepository extends JpaRepository<AccountEntity, UUID> {
    List<AccountEntity> findAllByCustomerIdOrderByCreatedAtDesc(UUID customerId);
    Optional<AccountEntity> findByAccountIdAndCustomerId(UUID accountId, UUID customerId);
}
