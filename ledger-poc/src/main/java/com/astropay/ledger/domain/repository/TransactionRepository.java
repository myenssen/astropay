package com.astropay.ledger.domain.repository;

import com.astropay.ledger.domain.model.Transaction;

import java.util.Optional;
import java.util.UUID;

public interface TransactionRepository {
    
    Optional<Transaction> findByIdempotencyKey(String idempotencyKey);
    
    Optional<Transaction> findById(UUID transactionId);
    
    Transaction save(Transaction transaction);
    
    void updateStatus(UUID transactionId, com.astropay.ledger.domain.model.TransactionStatus status);
}
