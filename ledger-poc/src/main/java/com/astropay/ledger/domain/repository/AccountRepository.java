package com.astropay.ledger.domain.repository;

import com.astropay.ledger.domain.model.Account;

import java.util.Optional;
import java.util.UUID;

public interface AccountRepository {
    
    Optional<Account> findByUserIdForUpdate(UUID userId);
    
    Optional<Account> findByAccountId(UUID accountId);
    
    void updateBalance(Account account);
    
    Account save(Account account);
}
