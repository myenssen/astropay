package com.astropay.ledger.domain.model;

import lombok.Builder;
import lombok.Value;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Value
@Builder
public class Transaction {
    UUID transactionId;
    String idempotencyKey;
    UUID sourceAccountId;
    UUID destinationAccountId;
    BigDecimal amount;
    String currency;
    TransactionStatus status;
    Instant createdAt;
    
    public boolean isCompleted() {
        return status == TransactionStatus.COMPLETED;
    }
    
    public boolean isPending() {
        return status == TransactionStatus.PENDING;
    }
    
    public Transaction markAsCompleted() {
        return Transaction.builder()
                .transactionId(this.transactionId)
                .idempotencyKey(this.idempotencyKey)
                .sourceAccountId(this.sourceAccountId)
                .destinationAccountId(this.destinationAccountId)
                .amount(this.amount)
                .currency(this.currency)
                .status(TransactionStatus.COMPLETED)
                .createdAt(this.createdAt)
                .build();
    }
    
    public Transaction markAsFailed() {
        return Transaction.builder()
                .transactionId(this.transactionId)
                .idempotencyKey(this.idempotencyKey)
                .sourceAccountId(this.sourceAccountId)
                .destinationAccountId(this.destinationAccountId)
                .amount(this.amount)
                .currency(this.currency)
                .status(TransactionStatus.FAILED)
                .createdAt(this.createdAt)
                .build();
    }
}
