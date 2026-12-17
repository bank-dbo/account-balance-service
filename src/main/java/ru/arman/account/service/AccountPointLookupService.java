package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
import java.util.concurrent.Semaphore;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import ru.arman.account.repository.AccountRepository;

@Service
@RequiredArgsConstructor
public class AccountPointLookupService {
    private final AccountRepository accountRepository;
    private final AbsAccountStateClient absAccountStateClient;
    private final GrpcAccountProjectionWriter projectionWriter;
    private final Semaphore absGrpcCallLimiter;

    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public void loadIfMissing(UUID generationId, UUID accountId, UUID customerId) {
        if (accountRepository.findByAccountIdAndGenerationId(accountId, generationId).isPresent()) {
            return;
        }
        if (!absGrpcCallLimiter.tryAcquire()) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE, "ABS account lookup capacity is temporarily exhausted");
        }
        try {
            // Recheck after acquiring the permit: another request may have populated the projection meanwhile.
            if (accountRepository.findByAccountIdAndGenerationId(accountId, generationId).isPresent()) {
                return;
            }
            var state = absAccountStateClient.getAccountState(accountId, customerId);
            projectionWriter.persist(generationId, accountId, customerId, state);
        } finally {
            absGrpcCallLimiter.release();
        }
    }
}
