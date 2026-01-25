package com.astropay.ledger.application.dto;

import com.astropay.ledger.domain.model.Transaction;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TransferResult {
    private UUID transactionId;
    private String status;
    private String message;
    
    public static TransferResult fromCompleted(Transaction transaction) {
        return TransferResult.builder()
                .transactionId(transaction.getTransactionId())
                .status("COMPLETED")
                .message("Transfer completed successfully")
                .build();
    }
    
    public static TransferResult fromCached(UUID transactionId) {
        return TransferResult.builder()
                .transactionId(transactionId)
                .status("COMPLETED")
                .message("Transfer already processed (idempotency)")
                .build();
    }
    
    public static TransferResult fromExisting(Transaction transaction) {
        return TransferResult.builder()
                .transactionId(transaction.getTransactionId())
                .status(transaction.getStatus().name())
                .message("Transfer already exists (idempotency)")
                .build();
    }
}
