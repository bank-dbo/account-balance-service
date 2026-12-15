package ru.arman.account.service;

import io.grpc.StatusRuntimeException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import ru.arman.account.entity.ProjectionGenerationCutoverRequestEntity;
import ru.arman.account.grpc.v1.CreateCutoverBarrierRequest;
import ru.arman.account.grpc.v1.CreateCutoverBarrierResponse;
import ru.arman.account.grpc.v1.AccountBalanceSyncServiceGrpc;
import ru.arman.account.repository.AccountSyncPartitionStateRepository;

@Slf4j
@Service
@RequiredArgsConstructor
public class ProjectionCutoverBarrierRequestService {
    private static final String SYNC_NAME = "ACCOUNT_STATE";
    private static final long RPC_DEADLINE_SECONDS = 15;

    private final AccountBalanceSyncServiceGrpc.AccountBalanceSyncServiceBlockingStub absStub;
    private final ProjectionCutoverBarrierService barrierService;
    private final AccountSyncPartitionStateRepository syncPartitionRepository;

    public void requestAndRegister(UUID generationId) {
        ProjectionGenerationCutoverRequestEntity request =
                barrierService.prepareCutoverRequest(generationId);
        if ("REGISTERED".equals(request.getStatus())) {
            log.info("Cutover barrier is already registered for generation {}", generationId);
            return;
        }

        List<Integer> expectedPartitions = syncPartitionRepository.findAll().stream()
                .filter(row -> SYNC_NAME.equals(row.getId().getSyncName())
                        && generationId.equals(row.getId().getGenerationId())
                        && request.getKafkaTopic().equals(row.getId().getTopic()))
                .map(row -> row.getId().getPartitionId())
                .sorted()
                .toList();

        try {
            CreateCutoverBarrierRequest grpcRequest = CreateCutoverBarrierRequest.newBuilder()
                    .setSnapshotId(request.getSnapshotId())
                    .setCutoverRequestId(request.getCutoverRequestId())
                    .setKafkaTopic(request.getKafkaTopic())
                    .addAllExpectedPartitions(expectedPartitions)
                    .build();

            CreateCutoverBarrierResponse response = absStub
                    .withDeadlineAfter(RPC_DEADLINE_SECONDS, TimeUnit.SECONDS)
                    .createCutoverBarrier(grpcRequest);

            validateResponse(request, expectedPartitions, response);

            barrierService.completeCutoverRequest(
                    generationId,
                    response.getSnapshotId(),
                    response.getCutoverRequestId(),
                    response.getBarrierId(),
                    response.getKafkaTopic(),
                    response.getPartitionsList()
            );

            log.info("Cutover barrier registered: generation={}, requestId={}, barrierId={}, topic={}, partitions={}",
                    generationId, request.getCutoverRequestId(), response.getBarrierId(),
                    response.getKafkaTopic(), response.getPartitionsList());
        } catch (RuntimeException exception) {
            barrierService.recordCutoverRequestFailure(generationId, exception);
            throw exception;
        }
    }

    private void validateResponse(
            ProjectionGenerationCutoverRequestEntity request,
            List<Integer> expectedPartitions,
            CreateCutoverBarrierResponse response
    ) {
        requireEquals(request.getSnapshotId(), response.getSnapshotId(), "snapshotId");
        requireEquals(request.getCutoverRequestId(), response.getCutoverRequestId(), "cutoverRequestId");
        requireEquals(request.getKafkaTopic(), response.getKafkaTopic(), "kafkaTopic");
        if (response.getBarrierId().isBlank()) {
            throw new IllegalStateException("ABS returned an empty barrierId");
        }

        List<Integer> actualPartitions = response.getPartitionsList();
        Set<Integer> expected = new HashSet<>(expectedPartitions);
        Set<Integer> actual = new HashSet<>(actualPartitions);
        if (actualPartitions.size() != actual.size() || !expected.equals(actual)) {
            throw new IllegalStateException("ABS barrier response partitions do not match the snapshot partition set");
        }
    }

    private void requireEquals(String expected, String actual, String field) {
        if (!expected.equals(actual)) {
            throw new IllegalStateException("ABS cutover barrier response has mismatched " + field);
        }
    }
}
