package com.astropay.ledger.domain.service;

import java.util.UUID;

public interface EventPublisher {
    
    void publishTransferCompleted(UUID transactionId, UUID sourceUserId, 
                                  UUID destinationUserId, String amount, String currency);
}
