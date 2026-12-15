package ru.arman.account.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.ProcessedEventEntity;
import ru.arman.account.entity.ProcessedEventEntity.ProcessedEventId;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEventEntity, ProcessedEventId> {
}
