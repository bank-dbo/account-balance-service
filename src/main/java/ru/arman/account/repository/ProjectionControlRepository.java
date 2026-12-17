package ru.arman.account.repository;

import jakarta.persistence.LockModeType;
import java.util.Optional;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import ru.arman.account.entity.ProjectionControlEntity;

public interface ProjectionControlRepository extends JpaRepository<ProjectionControlEntity, String> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select control from ProjectionControlEntity control where control.controlKey = :controlKey")
    Optional<ProjectionControlEntity> findByControlKeyForUpdate(@Param("controlKey") String controlKey);

    @Lock(LockModeType.PESSIMISTIC_READ)
    @Query("select control from ProjectionControlEntity control where control.controlKey = :controlKey")
    Optional<ProjectionControlEntity> findByControlKeyForShare(@Param("controlKey") String controlKey);
}
