package com.astropay.ledger.infrastructure.messaging;

import com.astropay.ledger.domain.service.EventPublisher;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class KafkaEventPublisher implements EventPublisher {
    
    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    
    @Override
    public void publishTransferCompleted(UUID transactionId, UUID sourceAccountId, 
                                        UUID destinationAccountId, String amount, String currency) {
        Map<String, Object> event = Map.of(
            "eventType", "TRANSFER_COMPLETED",
            "transactionId", transactionId.toString(),
            "sourceAccountId", sourceAccountId.toString(),
            "destinationAccountId", destinationAccountId.toString(),
            "amount", amount,
            "currency", currency,
            "timestamp", java.time.Instant.now().toString()
        );
        
        try {
            String eventJson = objectMapper.writeValueAsString(event);
            
            String sql = """
                INSERT INTO outbox_events (aggregate_id, event_type, payload, status)
                VALUES (?, ?, ?::jsonb, 'PENDING')
                """;
            
            jdbcTemplate.update(sql, transactionId, "TRANSFER_COMPLETED", eventJson);
            
            log.info("Event saved to outbox: transactionId={}", transactionId);
            
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize event: transactionId={}", transactionId, e);
            throw new RuntimeException("Event serialization failed", e);
        }
    }
}
