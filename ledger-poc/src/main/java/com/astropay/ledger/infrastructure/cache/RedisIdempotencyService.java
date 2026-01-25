package com.astropay.ledger.infrastructure.cache;

import com.astropay.ledger.domain.service.IdempotencyService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
@RequiredArgsConstructor
@Slf4j
public class RedisIdempotencyService implements IdempotencyService {
    
    private final RedisTemplate<String, String> redisTemplate;
    private static final String KEY_PREFIX = "transfer:";
    private static final long TTL_HOURS = 24;
    
    @Override
    public Optional<UUID> getCachedTransactionId(String idempotencyKey) {
        try {
            String key = KEY_PREFIX + idempotencyKey;
            String transactionId = redisTemplate.opsForValue().get(key);
            
            if (transactionId != null) {
                log.debug("Idempotency key found in Redis: {}", idempotencyKey);
                return Optional.of(UUID.fromString(transactionId));
            }
            
            return Optional.empty();
        } catch (Exception e) {
            log.error("Error reading from Redis, will fallback to database: {}", e.getMessage());
            return Optional.empty();
        }
    }
    
    @Override
    public void cacheTransactionId(String idempotencyKey, UUID transactionId) {
        try {
            String key = KEY_PREFIX + idempotencyKey;
            redisTemplate.opsForValue().set(key, transactionId.toString(), TTL_HOURS, TimeUnit.HOURS);
            log.debug("Cached idempotency key in Redis: {}", idempotencyKey);
        } catch (Exception e) {
            log.error("Error writing to Redis: {}", e.getMessage());
        }
    }
}
