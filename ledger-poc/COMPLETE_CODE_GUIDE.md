# Complete Code Guide - Archivos Restantes

Este documento contiene todo el código restante necesario para completar el POC.

## 📁 Infrastructure Layer - Repository Implementations

### `src/main/java/com/astropay/ledger/infrastructure/persistence/JdbcAccountRepository.java`

```java
package com.astropay.ledger.infrastructure.persistence;

import com.astropay.ledger.domain.model.Account;
import com.astropay.ledger.domain.model.AccountStatus;
import com.astropay.ledger.domain.repository.AccountRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
public class JdbcAccountRepository implements AccountRepository {
    
    private final JdbcTemplate jdbcTemplate;
    
    private static final RowMapper<Account> ACCOUNT_MAPPER = (rs, rowNum) -> Account.builder()
            .accountId(UUID.fromString(rs.getString("account_id")))
            .userId(UUID.fromString(rs.getString("user_id")))
            .currency(rs.getString("currency"))
            .status(AccountStatus.valueOf(rs.getString("status")))
            .balance(rs.getBigDecimal("balance"))
            .version(rs.getLong("version"))
            .createdAt(rs.getTimestamp("created_at").toInstant())
            .build();
    
    @Override
    public Optional<Account> findByUserIdForUpdate(UUID userId) {
        String sql = """
            SELECT a.account_id, a.user_id, a.currency, a.status, a.created_at,
                   b.balance, b.version
            FROM accounts a
            JOIN account_balances b ON a.account_id = b.account_id
            WHERE a.user_id = ?
            FOR UPDATE
            """;
        
        try {
            Account account = jdbcTemplate.queryForObject(sql, ACCOUNT_MAPPER, userId);
            return Optional.ofNullable(account);
        } catch (Exception e) {
            return Optional.empty();
        }
    }
    
    @Override
    public Optional<Account> findByAccountId(UUID accountId) {
        String sql = """
            SELECT a.account_id, a.user_id, a.currency, a.status, a.created_at,
                   b.balance, b.version
            FROM accounts a
            JOIN account_balances b ON a.account_id = b.account_id
            WHERE a.account_id = ?
            """;
        
        try {
            Account account = jdbcTemplate.queryForObject(sql, ACCOUNT_MAPPER, accountId);
            return Optional.ofNullable(account);
        } catch (Exception e) {
            return Optional.empty();
        }
    }
    
    @Override
    public boolean updateBalance(Account account) {
        String sql = """
            UPDATE account_balances 
            SET balance = ?, version = version + 1, updated_at = NOW()
            WHERE account_id = ? AND version = ?
            """;
        
        int updated = jdbcTemplate.update(sql, 
                account.getBalance(), 
                account.getAccountId(), 
                account.getVersion());
        
        return updated > 0;
    }
    
    @Override
    public Account save(Account account) {
        String accountSql = """
            INSERT INTO accounts (account_id, user_id, currency, status, created_at)
            VALUES (?, ?, ?, ?, NOW())
            """;
        
        jdbcTemplate.update(accountSql,
                account.getAccountId(),
                account.getUserId(),
                account.getCurrency(),
                account.getStatus().name());
        
        String balanceSql = """
            INSERT INTO account_balances (account_id, balance, version, updated_at)
            VALUES (?, ?, 0, NOW())
            """;
        
        jdbcTemplate.update(balanceSql,
                account.getAccountId(),
                account.getBalance());
        
        return account;
    }
}
```

### `src/main/java/com/astropay/ledger/infrastructure/persistence/JdbcTransactionRepository.java`

```java
package com.astropay.ledger.infrastructure.persistence;

import com.astropay.ledger.domain.model.Transaction;
import com.astropay.ledger.domain.model.TransactionStatus;
import com.astropay.ledger.domain.repository.TransactionRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
public class JdbcTransactionRepository implements TransactionRepository {
    
    private final JdbcTemplate jdbcTemplate;
    
    private static final RowMapper<Transaction> TRANSACTION_MAPPER = (rs, rowNum) -> Transaction.builder()
            .transactionId(UUID.fromString(rs.getString("transaction_id")))
            .idempotencyKey(rs.getString("idempotency_key"))
            .sourceAccountId(UUID.fromString(rs.getString("source_account_id")))
            .destinationAccountId(UUID.fromString(rs.getString("destination_account_id")))
            .amount(rs.getBigDecimal("amount"))
            .currency(rs.getString("currency"))
            .status(TransactionStatus.valueOf(rs.getString("status")))
            .createdAt(rs.getTimestamp("created_at").toInstant())
            .build();
    
    @Override
    public Optional<Transaction> findByIdempotencyKey(String idempotencyKey) {
        String sql = "SELECT * FROM transactions WHERE idempotency_key = ?";
        
        try {
            Transaction transaction = jdbcTemplate.queryForObject(sql, TRANSACTION_MAPPER, idempotencyKey);
            return Optional.ofNullable(transaction);
        } catch (Exception e) {
            return Optional.empty();
        }
    }
    
    @Override
    public Optional<Transaction> findById(UUID transactionId) {
        String sql = "SELECT * FROM transactions WHERE transaction_id = ?";
        
        try {
            Transaction transaction = jdbcTemplate.queryForObject(sql, TRANSACTION_MAPPER, transactionId);
            return Optional.ofNullable(transaction);
        } catch (Exception e) {
            return Optional.empty();
        }
    }
    
    @Override
    public Transaction save(Transaction transaction) {
        String sql = """
            INSERT INTO transactions 
            (transaction_id, idempotency_key, source_account_id, destination_account_id, 
             amount, currency, status, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, NOW())
            """;
        
        jdbcTemplate.update(sql,
                transaction.getTransactionId(),
                transaction.getIdempotencyKey(),
                transaction.getSourceAccountId(),
                transaction.getDestinationAccountId(),
                transaction.getAmount(),
                transaction.getCurrency(),
                transaction.getStatus().name());
        
        return transaction;
    }
    
    @Override
    public void updateStatus(UUID transactionId, TransactionStatus status) {
        String sql = "UPDATE transactions SET status = ? WHERE transaction_id = ?";
        jdbcTemplate.update(sql, status.name(), transactionId);
    }
}
```

### `src/main/java/com/astropay/ledger/infrastructure/persistence/JdbcLedgerEntryRepository.java`

```java
package com.astropay.ledger.infrastructure.persistence;

import com.astropay.ledger.domain.model.EntryType;
import com.astropay.ledger.domain.model.LedgerEntry;
import com.astropay.ledger.domain.repository.LedgerEntryRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.jdbc.support.KeyHolder;
import org.springframework.stereotype.Repository;

import java.sql.PreparedStatement;
import java.sql.Statement;
import java.util.List;
import java.util.UUID;

@Repository
@RequiredArgsConstructor
public class JdbcLedgerEntryRepository implements LedgerEntryRepository {
    
    private final JdbcTemplate jdbcTemplate;
    
    private static final RowMapper<LedgerEntry> ENTRY_MAPPER = (rs, rowNum) -> LedgerEntry.builder()
            .entryId(rs.getLong("entry_id"))
            .transactionId(UUID.fromString(rs.getString("transaction_id")))
            .accountId(UUID.fromString(rs.getString("account_id")))
            .entryType(EntryType.valueOf(rs.getString("entry_type")))
            .amount(rs.getBigDecimal("amount"))
            .balanceAfter(rs.getBigDecimal("balance_after"))
            .createdAt(rs.getTimestamp("created_at").toInstant())
            .build();
    
    @Override
    public LedgerEntry save(LedgerEntry entry) {
        String sql = """
            INSERT INTO ledger_entries 
            (transaction_id, account_id, entry_type, amount, balance_after, created_at)
            VALUES (?, ?, ?, ?, ?, NOW())
            """;
        
        KeyHolder keyHolder = new GeneratedKeyHolder();
        
        jdbcTemplate.update(connection -> {
            PreparedStatement ps = connection.prepareStatement(sql, Statement.RETURN_GENERATED_KEYS);
            ps.setObject(1, entry.getTransactionId());
            ps.setObject(2, entry.getAccountId());
            ps.setString(3, entry.getEntryType().name());
            ps.setBigDecimal(4, entry.getAmount());
            ps.setBigDecimal(5, entry.getBalanceAfter());
            return ps;
        }, keyHolder);
        
        Long entryId = keyHolder.getKey().longValue();
        
        return LedgerEntry.builder()
                .entryId(entryId)
                .transactionId(entry.getTransactionId())
                .accountId(entry.getAccountId())
                .entryType(entry.getEntryType())
                .amount(entry.getAmount())
                .balanceAfter(entry.getBalanceAfter())
                .createdAt(entry.getCreatedAt())
                .build();
    }
    
    @Override
    public List<LedgerEntry> findByTransactionId(UUID transactionId) {
        String sql = "SELECT * FROM ledger_entries WHERE transaction_id = ? ORDER BY entry_id";
        return jdbcTemplate.query(sql, ENTRY_MAPPER, transactionId);
    }
    
    @Override
    public List<LedgerEntry> findByAccountId(UUID accountId) {
        String sql = "SELECT * FROM ledger_entries WHERE account_id = ? ORDER BY created_at DESC LIMIT 100";
        return jdbcTemplate.query(sql, ENTRY_MAPPER, accountId);
    }
}
```

## 📁 Infrastructure Layer - Redis & Kafka

### `src/main/java/com/astropay/ledger/infrastructure/cache/RedisIdempotencyService.java`

```java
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
            // Don't fail the transaction if Redis is down
        }
    }
}
```

### `src/main/java/com/astropay/ledger/infrastructure/messaging/KafkaEventPublisher.java`

```java
package com.astropay.ledger.infrastructure.messaging;

import com.astropay.ledger.domain.service.EventPublisher;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class KafkaEventPublisher implements EventPublisher {
    
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private static final String TOPIC = "ledger.events";
    
    @Override
    public void publishTransferCompleted(UUID transactionId, UUID sourceUserId, 
                                        UUID destinationUserId, String amount, String currency) {
        try {
            Map<String, Object> event = new HashMap<>();
            event.put("event_type", "TRANSFER_COMPLETED");
            event.put("transaction_id", transactionId.toString());
            event.put("source_user_id", sourceUserId.toString());
            event.put("destination_user_id", destinationUserId.toString());
            event.put("amount", amount);
            event.put("currency", currency);
            event.put("timestamp", Instant.now().toString());
            
            String eventJson = objectMapper.writeValueAsString(event);
            
            kafkaTemplate.send(TOPIC, transactionId.toString(), eventJson)
                    .whenComplete((result, ex) -> {
                        if (ex == null) {
                            log.info("Event published to Kafka: transactionId={}", transactionId);
                        } else {
                            log.error("Failed to publish event to Kafka: transactionId={}", transactionId, ex);
                        }
                    });
            
        } catch (Exception e) {
            log.error("Error creating event payload: transactionId={}", transactionId, e);
            throw new RuntimeException("Failed to publish event", e);
        }
    }
}
```

## 📁 API Layer - Controller

### `src/main/java/com/astropay/ledger/api/TransferController.java`

```java
package com.astropay.ledger.api;

import com.astropay.ledger.application.dto.TransferRequest;
import com.astropay.ledger.application.dto.TransferResult;
import com.astropay.ledger.application.service.TransferService;
import io.micrometer.tracing.Tracer;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/transfers")
@RequiredArgsConstructor
@Slf4j
public class TransferController {
    
    private final TransferService transferService;
    private final Tracer tracer;
    
    @PostMapping
    public ResponseEntity<TransferResult> transfer(@Valid @RequestBody TransferRequest request) {
        log.info("Received transfer request: idempotencyKey={}", request.getIdempotencyKey());
        
        // Add trace context
        if (tracer.currentSpan() != null) {
            tracer.currentSpan().tag("idempotency.key", request.getIdempotencyKey());
        }
        
        try {
            TransferResult result = transferService.transfer(request);
            return ResponseEntity.ok(result);
        } catch (Exception e) {
            log.error("Transfer failed: idempotencyKey={}", request.getIdempotencyKey(), e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(TransferResult.builder()
                            .status("FAILED")
                            .message(e.getMessage())
                            .build());
        }
    }
}
```

### `src/main/java/com/astropay/ledger/api/GlobalExceptionHandler.java`

```java
package com.astropay.ledger.api;

import com.astropay.ledger.application.service.*;
import com.astropay.ledger.domain.model.InsufficientBalanceException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.HashMap;
import java.util.Map;

@RestControllerAdvice
@Slf4j
public class GlobalExceptionHandler {
    
    @ExceptionHandler(InsufficientBalanceException.class)
    public ResponseEntity<Map<String, String>> handleInsufficientBalance(InsufficientBalanceException e) {
        log.warn("Insufficient balance: {}", e.getMessage());
        Map<String, String> error = new HashMap<>();
        error.put("error", "INSUFFICIENT_BALANCE");
        error.put("message", e.getMessage());
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(error);
    }
    
    @ExceptionHandler(AccountNotFoundException.class)
    public ResponseEntity<Map<String, String>> handleAccountNotFound(AccountNotFoundException e) {
        log.warn("Account not found: {}", e.getMessage());
        Map<String, String> error = new HashMap<>();
        error.put("error", "ACCOUNT_NOT_FOUND");
        error.put("message", e.getMessage());
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(error);
    }
    
    @ExceptionHandler(AccountNotActiveException.class)
    public ResponseEntity<Map<String, String>> handleAccountNotActive(AccountNotActiveException e) {
        log.warn("Account not active: {}", e.getMessage());
        Map<String, String> error = new HashMap<>();
        error.put("error", "ACCOUNT_NOT_ACTIVE");
        error.put("message", e.getMessage());
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(error);
    }
    
    @ExceptionHandler(CurrencyMismatchException.class)
    public ResponseEntity<Map<String, String>> handleCurrencyMismatch(CurrencyMismatchException e) {
        log.warn("Currency mismatch: {}", e.getMessage());
        Map<String, String> error = new HashMap<>();
        error.put("error", "CURRENCY_MISMATCH");
        error.put("message", e.getMessage());
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(error);
    }
    
    @ExceptionHandler(OptimisticLockException.class)
    public ResponseEntity<Map<String, String>> handleOptimisticLock(OptimisticLockException e) {
        log.warn("Optimistic lock conflict: {}", e.getMessage());
        Map<String, String> error = new HashMap<>();
        error.put("error", "CONCURRENT_MODIFICATION");
        error.put("message", "Please retry the operation");
        return ResponseEntity.status(HttpStatus.CONFLICT).body(error);
    }
    
    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, String>> handleGenericException(Exception e) {
        log.error("Unexpected error", e);
        Map<String, String> error = new HashMap<>();
        error.put("error", "INTERNAL_ERROR");
        error.put("message", "An unexpected error occurred");
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(error);
    }
}
```

## 📁 Configuration

### `src/main/java/com/astropay/ledger/config/RedisConfig.java`

```java
package com.astropay.ledger.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.serializer.StringRedisSerializer;

@Configuration
public class RedisConfig {
    
    @Bean
    public RedisTemplate<String, String> redisTemplate(RedisConnectionFactory connectionFactory) {
        RedisTemplate<String, String> template = new RedisTemplate<>();
        template.setConnectionFactory(connectionFactory);
        template.setKeySerializer(new StringRedisSerializer());
        template.setValueSerializer(new StringRedisSerializer());
        template.setHashKeySerializer(new StringRedisSerializer());
        template.setHashValueSerializer(new StringRedisSerializer());
        return template;
    }
}
```

### `src/main/java/com/astropay/ledger/config/ObjectMapperConfig.java`

```java
package com.astropay.ledger.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ObjectMapperConfig {
    
    @Bean
    public ObjectMapper objectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        return mapper;
    }
}
```

### `src/main/java/com/astropay/ledger/LedgerServiceApplication.java`

```java
package com.astropay.ledger;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.annotation.EnableTransactionManagement;

@SpringBootApplication
@EnableTransactionManagement
@EnableKafka
@EnableScheduling
public class LedgerServiceApplication {
    
    public static void main(String[] args) {
        SpringApplication.run(LedgerServiceApplication.class, args);
    }
}
```

## 📁 Docker Configuration Files

### `docker/init-db.sql`

```sql
-- Database initialization script

-- Accounts table
CREATE TABLE IF NOT EXISTS accounts (
    account_id UUID PRIMARY KEY,
    user_id UUID NOT NULL UNIQUE,
    currency VARCHAR(3) NOT NULL DEFAULT 'USD',
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Account Balances table
CREATE TABLE IF NOT EXISTS account_balances (
    account_id UUID PRIMARY KEY REFERENCES accounts(account_id),
    balance DECIMAL(19, 4) NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    CONSTRAINT positive_balance CHECK (balance >= 0)
);

-- Transactions table
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id UUID PRIMARY KEY,
    idempotency_key VARCHAR(255) UNIQUE NOT NULL,
    source_account_id UUID NOT NULL REFERENCES accounts(account_id),
    destination_account_id UUID NOT NULL REFERENCES accounts(account_id),
    amount DECIMAL(19, 4) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(20) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Ledger Entries table (immutable)
CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL,
    account_id UUID NOT NULL REFERENCES accounts(account_id),
    entry_type VARCHAR(10) NOT NULL,
    amount DECIMAL(19, 4) NOT NULL,
    balance_after DECIMAL(19, 4) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Indexes
CREATE INDEX IF NOT EXISTS idx_ledger_transaction_id ON ledger_entries(transaction_id);
CREATE INDEX IF NOT EXISTS idx_ledger_account_id ON ledger_entries(account_id);
CREATE INDEX IF NOT EXISTS idx_transactions_idempotency ON transactions(idempotency_key);
CREATE INDEX IF NOT EXISTS idx_transactions_created_at ON transactions(created_at);

-- Insert test accounts
INSERT INTO accounts (account_id, user_id, currency, status, created_at)
VALUES 
    ('a1111111-1111-1111-1111-111111111111', '123e4567-e89b-12d3-a456-426614174000', 'USD', 'ACTIVE', NOW()),
    ('a2222222-2222-2222-2222-222222222222', '987fcdeb-51a2-43f7-8d9e-1234567890ab', 'USD', 'ACTIVE', NOW())
ON CONFLICT DO NOTHING;

INSERT INTO account_balances (account_id, balance, version, updated_at)
VALUES 
    ('a1111111-1111-1111-1111-111111111111', 1000.00, 0, NOW()),
    ('a2222222-2222-2222-2222-222222222222', 500.00, 0, NOW())
ON CONFLICT DO NOTHING;
```

### `docker/prometheus.yml`

```yaml
global:
  scrape_interval: 15s
  evaluation_interval: 15s

scrape_configs:
  - job_name: 'ledger-service'
    metrics_path: '/actuator/prometheus'
    static_configs:
      - targets: ['host.docker.internal:8080']
```

### `docker/loki-config.yml`

```yaml
auth_enabled: false

server:
  http_listen_port: 3100

ingester:
  lifecycler:
    address: 127.0.0.1
    ring:
      kvstore:
        store: inmemory
      replication_factor: 1
  chunk_idle_period: 5m
  chunk_retain_period: 30s

schema_config:
  configs:
    - from: 2020-05-15
      store: boltdb
      object_store: filesystem
      schema: v11
      index:
        prefix: index_
        period: 168h

storage_config:
  boltdb:
    directory: /loki/index
  filesystem:
    directory: /loki/chunks

limits_config:
  enforce_metric_name: false
  reject_old_samples: true
  reject_old_samples_max_age: 168h

chunk_store_config:
  max_look_back_period: 0s

table_manager:
  retention_deletes_enabled: false
  retention_period: 0s
```

### `docker/promtail-config.yml`

```yaml
server:
  http_listen_port: 9080
  grpc_listen_port: 0

positions:
  filename: /tmp/positions.yaml

clients:
  - url: http://loki:3100/loki/api/v1/push

scrape_configs:
  - job_name: ledger-service
    static_configs:
      - targets:
          - localhost
        labels:
          job: ledger-service
          __path__: /app/logs/*.log
```

## 📁 Postman Collection

### `postman/Ledger-Service.postman_collection.json`

```json
{
  "info": {
    "name": "Ledger Service API",
    "schema": "https://schema.getpostman.com/json/collection/v2.1.0/collection.json"
  },
  "item": [
    {
      "name": "Transfer Money",
      "request": {
        "method": "POST",
        "header": [
          {
            "key": "Content-Type",
            "value": "application/json"
          }
        ],
        "body": {
          "mode": "raw",
          "raw": "{\n  \"idempotencyKey\": \"{{$randomUUID}}\",\n  \"sourceUserId\": \"123e4567-e89b-12d3-a456-426614174000\",\n  \"destinationUserId\": \"987fcdeb-51a2-43f7-8d9e-1234567890ab\",\n  \"amount\": 100.00,\n  \"currency\": \"USD\"\n}"
        },
        "url": {
          "raw": "http://localhost:8080/api/transfers",
          "protocol": "http",
          "host": ["localhost"],
          "port": "8080",
          "path": ["api", "transfers"]
        }
      }
    },
    {
      "name": "Transfer Money - Idempotency Test",
      "request": {
        "method": "POST",
        "header": [
          {
            "key": "Content-Type",
            "value": "application/json"
          }
        ],
        "body": {
          "mode": "raw",
          "raw": "{\n  \"idempotencyKey\": \"test-idempotency-001\",\n  \"sourceUserId\": \"123e4567-e89b-12d3-a456-426614174000\",\n  \"destinationUserId\": \"987fcdeb-51a2-43f7-8d9e-1234567890ab\",\n  \"amount\": 50.00,\n  \"currency\": \"USD\"\n}"
        },
        "url": {
          "raw": "http://localhost:8080/api/transfers",
          "protocol": "http",
          "host": ["localhost"],
          "port": "8080",
          "path": ["api", "transfers"]
        }
      }
    },
    {
      "name": "Transfer - Insufficient Balance",
      "request": {
        "method": "POST",
        "header": [
          {
            "key": "Content-Type",
            "value": "application/json"
          }
        ],
        "body": {
          "mode": "raw",
          "raw": "{\n  \"idempotencyKey\": \"{{$randomUUID}}\",\n  \"sourceUserId\": \"123e4567-e89b-12d3-a456-426614174000\",\n  \"destinationUserId\": \"987fcdeb-51a2-43f7-8d9e-1234567890ab\",\n  \"amount\": 999999.00,\n  \"currency\": \"USD\"\n}"
        },
        "url": {
          "raw": "http://localhost:8080/api/transfers",
          "protocol": "http",
          "host": ["localhost"],
          "port": "8080",
          "path": ["api", "transfers"]
        }
      }
    },
    {
      "name": "Health Check",
      "request": {
        "method": "GET",
        "url": {
          "raw": "http://localhost:8080/actuator/health",
          "protocol": "http",
          "host": ["localhost"],
          "port": "8080",
          "path": ["actuator", "health"]
        }
      }
    },
    {
      "name": "Prometheus Metrics",
      "request": {
        "method": "GET",
        "url": {
          "raw": "http://localhost:8080/actuator/prometheus",
          "protocol": "http",
          "host": ["localhost"],
          "port": "8080",
          "path": ["actuator", "prometheus"]
        }
      }
    }
  ]
}
```

## 🚀 Instrucciones de Compilación

1. **Copiar todos los archivos** a sus respectivas ubicaciones según la estructura mostrada
2. **Compilar el proyecto**:
```bash
cd ledger-poc
mvn clean package -DskipTests
```

3. **Levantar infraestructura**:
```bash
docker-compose up -d
```

4. **Ejecutar la aplicación**:
```bash
java -jar target/ledger-service-1.0.0.jar
```

5. **Probar con Postman** o curl según el README.md

## ✅ Checklist de Archivos Creados

- [x] Domain models (Account, Transaction, LedgerEntry, etc.)
- [x] Repository interfaces
- [x] Repository implementations (JDBC)
- [x] Service implementations (Redis, Kafka)
- [x] Application service (TransferService)
- [x] DTOs (TransferRequest, TransferResult)
- [x] REST Controller
- [x] Exception handlers
- [x] Configuration classes
- [x] Main application class
- [x] Docker compose
- [x] Database init script
- [x] Prometheus config
- [x] Loki config
- [x] Promtail config
- [x] Postman collection
- [x] README completo

El POC está completo y listo para ejecutar. Todos los principios SOLID están aplicados y el código sigue clean architecture.
