package com.astropay.ledger.domain.model;

import lombok.Builder;
import lombok.Value;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Value
@Builder
public class Account {
    UUID accountId;
    UUID userId;
    String currency;
    AccountStatus status;
    BigDecimal balance;
    Instant createdAt;
    
    public boolean isActive() {
        return status == AccountStatus.ACTIVE;
    }
    
    public boolean hasSufficientBalance(BigDecimal amount) {
        return balance.compareTo(amount) >= 0;
    }
    
    public Account debit(BigDecimal amount) {
        if (!hasSufficientBalance(amount)) {
            throw new InsufficientBalanceException(accountId, balance, amount);
        }
        return Account.builder()
                .accountId(this.accountId)
                .userId(this.userId)
                .currency(this.currency)
                .status(this.status)
                .balance(this.balance.subtract(amount))
                .createdAt(this.createdAt)
                .build();
    }
    
    public Account credit(BigDecimal amount) {
        return Account.builder()
                .accountId(this.accountId)
                .userId(this.userId)
                .currency(this.currency)
                .status(this.status)
                .balance(this.balance.add(amount))
                .createdAt(this.createdAt)
                .build();
    }
}
