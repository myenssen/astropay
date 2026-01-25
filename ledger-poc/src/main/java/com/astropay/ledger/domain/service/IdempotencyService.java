package com.astropay.ledger.domain.service;

import java.util.Optional;
import java.util.UUID;

public interface IdempotencyService {
    
    Optional<UUID> getCachedTransactionId(String idempotencyKey);
    
    void cacheTransactionId(String idempotencyKey, UUID transactionId);
}
