package ru.arman.account.service;

import static io.grpc.Status.Code.DEADLINE_EXCEEDED;
import static io.grpc.Status.Code.NOT_FOUND;
import static io.grpc.Status.Code.UNAVAILABLE;

import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;
import ru.arman.account.grpc.AccountStateLookupServiceGrpc;
import ru.arman.account.grpc.GetAccountStateRequest;
import ru.arman.account.grpc.GetAccountStateResponse;

@Component
@RequiredArgsConstructor
public class AbsAccountStateClient {
    private final AccountStateLookupServiceGrpc.AccountStateLookupServiceBlockingStub blockingStub;
    private final Semaphore absGrpcCallLimiter;

    @Value("${app.abs.grpc.deadline}")
    private java.time.Duration deadline;

    public GetAccountStateResponse getAccountState(UUID accountId, UUID customerId) {
        GetAccountStateRequest request = GetAccountStateRequest.newBuilder()
                .setAccountId(accountId.toString())
                .setCustomerId(customerId.toString())
                .build();
        if (!absGrpcCallLimiter.tryAcquire()) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE, "ABS account lookup capacity is temporarily exhausted");
        }
        try {
            return blockingStub.withDeadlineAfter(deadline.toMillis(), TimeUnit.MILLISECONDS)
                    .getAccountState(request);
        } catch (io.grpc.StatusRuntimeException exception) {
            if (exception.getStatus().getCode() == NOT_FOUND) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Account not found");
            }
            if (exception.getStatus().getCode() == DEADLINE_EXCEEDED
                    || exception.getStatus().getCode() == UNAVAILABLE) {
                throw new ResponseStatusException(
                        HttpStatus.SERVICE_UNAVAILABLE, "ABS account lookup is temporarily unavailable", exception);
            }
            throw new ResponseStatusException(
                    HttpStatus.BAD_GATEWAY, "ABS account lookup failed", exception);
        } finally {
            absGrpcCallLimiter.release();
        }
    }
}
