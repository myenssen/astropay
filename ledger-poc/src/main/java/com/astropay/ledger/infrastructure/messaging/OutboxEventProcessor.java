package com.astropay.ledger.infrastructure.messaging;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;

@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxEventProcessor {
    
    private final JdbcTemplate jdbcTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    
    private static final String TOPIC = "ledger-events";
    private static final int BATCH_SIZE = 100;
    private static final int MAX_RETRIES = 3;
    
    @Scheduled(fixedDelay = 5000)
    @Transactional
    public void processOutboxEvents() {
        String selectSql = """
            SELECT id, aggregate_id, event_type, payload, retry_count
            FROM outbox_events
            WHERE status = 'PENDING' AND retry_count < ?
            ORDER BY created_at
            LIMIT ?
            """;
        
        List<Map<String, Object>> events = jdbcTemplate.queryForList(
            selectSql, MAX_RETRIES, BATCH_SIZE
        );
        
        if (events.isEmpty()) {
            return;
        }
        
        log.info("Processing {} outbox events", events.size());
        
        for (Map<String, Object> event : events) {
            Long id = ((Number) event.get("id")).longValue();
            String aggregateId = event.get("aggregate_id").toString();
            String payload = event.get("payload").toString();
            int retryCount = ((Number) event.get("retry_count")).intValue();
            
            try {
                kafkaTemplate.send(TOPIC, aggregateId, payload).get();
                
                String updateSql = """
                    UPDATE outbox_events
                    SET status = 'PROCESSED', processed_at = NOW()
                    WHERE id = ?
                    """;
                jdbcTemplate.update(updateSql, id);
                
                log.info("Event published successfully: id={}, aggregateId={}", id, aggregateId);
                
            } catch (Exception e) {
                log.error("Failed to publish event: id={}, retryCount={}", id, retryCount, e);
                
                String updateSql = """
                    UPDATE outbox_events
                    SET retry_count = retry_count + 1,
                        error_message = ?,
                        status = CASE WHEN retry_count + 1 >= ? THEN 'FAILED' ELSE 'PENDING' END
                    WHERE id = ?
                    """;
                jdbcTemplate.update(updateSql, e.getMessage(), MAX_RETRIES, id);
            }
        }
    }
}
