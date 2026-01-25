package com.astropay.ledger.domain.model;

import lombok.Builder;
import lombok.Value;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Value
@Builder
public class LedgerEntry {
    Long entryId;
    UUID transactionId;
    UUID accountId;
    EntryType entryType;
    BigDecimal amount;
    BigDecimal balanceAfter;
    Instant createdAt;
    
    public boolean isDebit() {
        return entryType == EntryType.DEBIT;
    }
    
    public boolean isCredit() {
        return entryType == EntryType.CREDIT;
    }
}
