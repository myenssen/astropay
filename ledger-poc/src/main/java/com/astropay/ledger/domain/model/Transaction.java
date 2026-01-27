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
}
