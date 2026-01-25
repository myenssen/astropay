package com.astropay.ledger.domain.model;

import java.math.BigDecimal;
import java.util.UUID;

public class InsufficientBalanceException extends RuntimeException {
    private final UUID accountId;
    private final BigDecimal currentBalance;
    private final BigDecimal requestedAmount;
    
    public InsufficientBalanceException(UUID accountId, BigDecimal currentBalance, BigDecimal requestedAmount) {
        super(String.format("Insufficient balance in account %s. Current: %s, Requested: %s", 
                accountId, currentBalance, requestedAmount));
        this.accountId = accountId;
        this.currentBalance = currentBalance;
        this.requestedAmount = requestedAmount;
    }
    
    public UUID getAccountId() {
        return accountId;
    }
    
    public BigDecimal getCurrentBalance() {
        return currentBalance;
    }
    
    public BigDecimal getRequestedAmount() {
        return requestedAmount;
    }
}
