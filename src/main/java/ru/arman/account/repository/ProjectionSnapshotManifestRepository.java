package ru.arman.account.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import ru.arman.account.entity.ProjectionSnapshotManifestEntity;

import java.util.UUID;

public interface ProjectionSnapshotManifestRepository
        extends JpaRepository<ProjectionSnapshotManifestEntity, UUID> {
}
