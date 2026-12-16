package ru.arman.account.service;

import java.util.UUID;
import lombok.RequiredArgsConstructor;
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

    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    public void loadIfMissing(UUID generationId, UUID accountId, UUID customerId) {
        if (accountRepository.findByAccountIdAndGenerationId(accountId, generationId).isPresent()) {
            return;
        }

        var state = absAccountStateClient.getAccountState(accountId, customerId);
        projectionWriter.persist(generationId, accountId, customerId, state);
    }
}
