package ru.arman.account.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.ProjectionControlEntity;

public interface ProjectionControlRepository extends JpaRepository<ProjectionControlEntity, String> {
}
