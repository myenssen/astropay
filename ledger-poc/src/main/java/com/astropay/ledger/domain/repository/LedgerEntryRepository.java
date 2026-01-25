package com.astropay.ledger.domain.repository;

import com.astropay.ledger.domain.model.LedgerEntry;

import java.util.List;
import java.util.UUID;

public interface LedgerEntryRepository {
    
    LedgerEntry save(LedgerEntry entry);
    
    List<LedgerEntry> findByTransactionId(UUID transactionId);
    
    List<LedgerEntry> findByAccountId(UUID accountId);
}
