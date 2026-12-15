package ru.arman.account.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.ProjectionGenerationCutoverRequestEntity;
import java.util.UUID;

public interface ProjectionGenerationCutoverRequestRepository
        extends JpaRepository<ProjectionGenerationCutoverRequestEntity, UUID> {
}
