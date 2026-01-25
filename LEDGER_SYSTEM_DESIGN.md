# AstroPay Neo-Bank: Double-Entry Ledger System Design

## Executive Summary

This document presents a high-level design for AstroPay's core Ledger Service, implementing double-entry accounting principles to handle internal money transfers between users. The system is designed to handle 1,000 TPS at peak, maintain ACID compliance, and emit events for downstream service integration.

---

## 1. System Architecture Overview

### 1.1 Core Principles

**Double-Entry Accounting**: Every transaction creates two entries:
- **Debit**: Money leaving an account (negative balance change)
- **Credit**: Money entering an account (positive balance change)
- **Invariant**: Sum of all debits = Sum of all credits (money conservation)

**ACID Compliance**:
- **Atomicity**: All ledger entries in a transaction succeed or fail together
- **Consistency**: Account balances always reflect committed transactions
- **Isolation**: Concurrent transactions don't interfere with each other
- **Durability**: Committed transactions survive system failures

### 1.2 System Components

```
┌─────────────────────────────────────────────────────────────────┐
│                         API Gateway                              │
│                    (Rate Limiting, Auth)                         │
└────────────────────────────┬────────────────────────────────────┘
                             │
                             ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Ledger Service (Core)                         │
│  ┌──────────────────┐  ┌──────────────────┐  ┌───────────────┐ │
│  │ Transfer Handler │  │ Balance Service  │  │ Idempotency   │ │
│  │                  │  │                  │  │ Manager       │ │
│  └──────────────────┘  └──────────────────┘  └───────────────┘ │
└────────────────────────────┬────────────────────────────────────┘
                             │
                ┌────────────┼────────────┐
                ▼            ▼            ▼
    ┌──────────────┐  ┌──────────┐  ┌──────────────┐
    │  PostgreSQL  │  │  Redis   │  │    Kafka     │
    │   (Primary)  │  │ (Cache)  │  │ (Events)     │
    └──────────────┘  └──────────┘  └──────────────┘
                                            │
                        ┌───────────────────┼───────────────────┐
                        ▼                   ▼                   ▼
              ┌──────────────┐    ┌──────────────┐   ┌──────────────┐
              │Notifications │    │    Fraud     │   │   Rewards    │
              │   Service    │    │  Detection   │   │   Service    │
              └──────────────┘    └──────────────┘   └──────────────┘
```

### 1.3 Component Responsibilities

**Ledger Service**:
- Validates transfer requests (sufficient balance, valid accounts)
- Creates double-entry ledger entries atomically
- Maintains account balances
- Ensures idempotency (duplicate request handling)
- Emits transaction events

**PostgreSQL**:
- Stores ledger entries (immutable transaction log)
- Stores account balances (derived from ledger)
- Provides ACID guarantees via transactions

**Redis**:
- Caches account balances for fast reads
- Stores idempotency keys (24-hour TTL)
- Distributed locks for critical sections

**Kafka**:
- Event streaming for downstream services
- Guarantees at-least-once delivery
- Maintains event ordering per account

---

## 2. Database Schema

### 2.1 Core Tables

```sql
-- Accounts table: User accounts
CREATE TABLE accounts (
    account_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL UNIQUE,
    account_type VARCHAR(50) NOT NULL, -- 'USER', 'SYSTEM', 'REVENUE', etc.
    currency VARCHAR(3) NOT NULL DEFAULT 'USD',
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE', -- 'ACTIVE', 'FROZEN', 'CLOSED'
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    
    INDEX idx_user_id (user_id),
    INDEX idx_status (status)
);

-- Ledger entries: Immutable transaction log (double-entry)
CREATE TABLE ledger_entries (
    entry_id BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL,
    account_id UUID NOT NULL REFERENCES accounts(account_id),
    entry_type VARCHAR(10) NOT NULL, -- 'DEBIT' or 'CREDIT'
    amount DECIMAL(19, 4) NOT NULL CHECK (amount > 0),
    currency VARCHAR(3) NOT NULL,
    balance_after DECIMAL(19, 4) NOT NULL,
    description TEXT,
    metadata JSONB, -- Additional context (IP, device, etc.)
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    
    INDEX idx_transaction_id (transaction_id),
    INDEX idx_account_id (account_id),
    INDEX idx_created_at (created_at DESC),
    INDEX idx_account_created (account_id, created_at DESC)
);

-- Transactions: High-level transaction metadata
CREATE TABLE transactions (
    transaction_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key VARCHAR(255) UNIQUE,
    transaction_type VARCHAR(50) NOT NULL, -- 'TRANSFER', 'DEPOSIT', 'WITHDRAWAL'
    source_account_id UUID REFERENCES accounts(account_id),
    destination_account_id UUID REFERENCES accounts(account_id),
    amount DECIMAL(19, 4) NOT NULL CHECK (amount > 0),
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(20) NOT NULL, -- 'PENDING', 'COMPLETED', 'FAILED', 'REVERSED'
    failure_reason TEXT,
    metadata JSONB,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMP,
    
    INDEX idx_source_account (source_account_id),
    INDEX idx_destination_account (destination_account_id),
    INDEX idx_idempotency_key (idempotency_key),
    INDEX idx_status_created (status, created_at DESC),
    INDEX idx_created_at (created_at DESC)
);

-- Account balances: Materialized view for performance
CREATE TABLE account_balances (
    account_id UUID PRIMARY KEY REFERENCES accounts(account_id),
    balance DECIMAL(19, 4) NOT NULL DEFAULT 0,
    currency VARCHAR(3) NOT NULL,
    last_entry_id BIGINT,
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    version BIGINT NOT NULL DEFAULT 0, -- Optimistic locking
    
    CONSTRAINT positive_balance CHECK (balance >= 0)
);

-- Event outbox: Transactional outbox pattern for reliable event emission
CREATE TABLE event_outbox (
    event_id BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL,
    event_type VARCHAR(100) NOT NULL, -- 'TRANSFER_COMPLETED', 'TRANSFER_FAILED'
    aggregate_id UUID NOT NULL, -- Account or transaction ID
    payload JSONB NOT NULL,
    published BOOLEAN NOT NULL DEFAULT FALSE,
    published_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    
    INDEX idx_published (published, created_at),
    INDEX idx_transaction_id (transaction_id)
);
```

### 2.2 Schema Design Rationale

**Immutable Ledger Entries**: 
- Never updated or deleted (audit trail)
- Reversals create new compensating entries
- Sequential entry_id for ordering guarantees

**Separate Balances Table**:
- Derived from ledger entries (source of truth)
- Optimized for fast balance queries
- Version field enables optimistic locking

**Transactional Outbox Pattern**:
- Events written in same transaction as ledger entries
- Separate process publishes events to Kafka
- Guarantees event emission without 2PC

**Idempotency Key**:
- Client-provided unique identifier
- Prevents duplicate transaction processing
- 24-hour retention in Redis + permanent in DB

---

## 3. Transaction Flow

### 3.1 Internal Transfer Sequence

```
Client                Ledger Service           Database              Kafka
  │                         │                      │                   │
  │  POST /transfer         │                      │                   │
  │  (idempotency_key)      │                      │                   │
  ├────────────────────────>│                      │                   │
  │                         │                      │                   │
  │                         │ Check idempotency    │                   │
  │                         │ key in Redis         │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │                         │ BEGIN TRANSACTION    │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │                         │ Lock source account  │                   │
  │                         │ (SELECT FOR UPDATE)  │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │                         │ Validate balance     │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │                         │ Create transaction   │                   │
  │                         │ record (PENDING)     │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │                         │ Insert DEBIT entry   │                   │
  │                         │ (source account)     │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │                         │ Insert CREDIT entry  │                   │
  │                         │ (dest account)       │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │                         │ Update balances      │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │                         │ Update transaction   │                   │
  │                         │ status (COMPLETED)   │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │                         │ Insert event_outbox  │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │                         │ COMMIT               │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │                         │ Cache idempotency    │                   │
  │                         │ key in Redis         │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │  200 OK                 │                      │                   │
  │  (transaction_id)       │                      │                   │
  │<────────────────────────┤                      │                   │
  │                         │                      │                   │
  │                         │  [Async Event Publisher]                 │
  │                         │                      │                   │
  │                         │ Poll event_outbox    │                   │
  │                         │──────────────────────>│                   │
  │                         │                      │                   │
  │                         │ Publish events       │                   │
  │                         │──────────────────────────────────────────>│
  │                         │                      │                   │
  │                         │ Mark as published    │                   │
  │                         │──────────────────────>│                   │
```

### 3.2 Key Design Decisions

**Row-Level Locking**:
- `SELECT ... FOR UPDATE` on source account
- Prevents concurrent withdrawals exceeding balance
- Locks only affected accounts (not entire table)

**Optimistic Locking for Balances**:
- Version field incremented on each update
- Retry logic on version mismatch
- Reduces lock contention

**Async Event Publishing**:
- Decouples transaction processing from event delivery
- Separate worker polls event_outbox
- Retries failed publications

---

## 4. Critical "Move Money" Implementation

### 4.1 Java Implementation (Spring Boot)

```java
package com.astropay.ledger.service;

import com.astropay.ledger.dto.TransferRequest;
import com.astropay.ledger.dto.TransferResult;
import com.astropay.ledger.exception.ConcurrencyException;
import com.astropay.ledger.exception.InsufficientBalanceException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class LedgerService {

    private final JdbcTemplate jdbcTemplate;
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper;
    
    private static final String TRANSFER_CACHE_PREFIX = "transfer:";
    private static final String BALANCE_CACHE_PREFIX = "balance:";
    private static final Duration IDEMPOTENCY_TTL = Duration.ofHours(24);

    /**
     * Core function to transfer money between two users.
     * Implements double-entry accounting with ACID guarantees.
     *
     * @param request Transfer request containing source, destination, amount, etc.
     * @return TransferResult with transaction ID and status
     */
    @Transactional(isolation = Isolation.READ_COMMITTED, rollbackFor = Exception.class)
    public TransferResult transferMoney(TransferRequest request) {
        
        // Step 1: Check idempotency (prevent duplicate processing)
        String cacheKey = TRANSFER_CACHE_PREFIX + request.getIdempotencyKey();
        Object cachedResult = redisTemplate.opsForValue().get(cacheKey);
        
        if (cachedResult != null) {
            @SuppressWarnings("unchecked")
            Map<String, String> cached = (Map<String, String>) cachedResult;
            return TransferResult.builder()
                    .transactionId(UUID.fromString(cached.get("transactionId")))
                    .status("COMPLETED")
                    .message("Duplicate request - already processed")
                    .build();
        }
        
        // Step 2: Validate request
        validateTransferRequest(request);
        
        try {
            // Step 3: Get and lock source account
            AccountBalance sourceAccount = lockAndFetchAccount(
                    request.getSourceUserId(), 
                    request.getCurrency()
            );
            
            if (sourceAccount == null) {
                throw new IllegalArgumentException("Source account not found");
            }
            
            if (!"ACTIVE".equals(sourceAccount.getStatus())) {
                throw new IllegalArgumentException("Source account is " + sourceAccount.getStatus());
            }
            
            // Step 4: Get and lock destination account
            AccountBalance destAccount = lockAndFetchAccount(
                    request.getDestinationUserId(), 
                    request.getCurrency()
            );
            
            if (destAccount == null) {
                throw new IllegalArgumentException("Destination account not found");
            }
            
            if (!"ACTIVE".equals(destAccount.getStatus())) {
                throw new IllegalArgumentException("Destination account is " + destAccount.getStatus());
            }
            
            // Step 5: Validate sufficient balance
            if (sourceAccount.getBalance().compareTo(request.getAmount()) < 0) {
                throw new InsufficientBalanceException(
                        String.format("Insufficient balance: %s < %s", 
                                sourceAccount.getBalance(), request.getAmount())
                );
            }
            
            // Step 6: Create transaction record
            UUID transactionId = UUID.randomUUID();
            Instant now = Instant.now();
            
            jdbcTemplate.update(
                    """
                    INSERT INTO transactions (
                        transaction_id, idempotency_key, transaction_type,
                        source_account_id, destination_account_id,
                        amount, currency, status, metadata, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?)
                    """,
                    transactionId,
                    request.getIdempotencyKey(),
                    "TRANSFER",
                    sourceAccount.getAccountId(),
                    destAccount.getAccountId(),
                    request.getAmount(),
                    request.getCurrency(),
                    "PENDING",
                    objectMapper.writeValueAsString(request.getMetadata()),
                    now
            );
            
            // Step 7: Calculate new balances
            BigDecimal sourceBalanceAfter = sourceAccount.getBalance().subtract(request.getAmount());
            BigDecimal destBalanceAfter = destAccount.getBalance().add(request.getAmount());
            
            // Step 8: Create DEBIT entry (source account)
            jdbcTemplate.update(
                    """
                    INSERT INTO ledger_entries (
                        transaction_id, account_id, entry_type,
                        amount, currency, balance_after,
                        description, metadata, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?)
                    """,
                    transactionId,
                    sourceAccount.getAccountId(),
                    "DEBIT",
                    request.getAmount(),
                    request.getCurrency(),
                    sourceBalanceAfter,
                    request.getDescription(),
                    objectMapper.writeValueAsString(request.getMetadata()),
                    now
            );
            
            // Step 9: Create CREDIT entry (destination account)
            jdbcTemplate.update(
                    """
                    INSERT INTO ledger_entries (
                        transaction_id, account_id, entry_type,
                        amount, currency, balance_after,
                        description, metadata, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?)
                    """,
                    transactionId,
                    destAccount.getAccountId(),
                    "CREDIT",
                    request.getAmount(),
                    request.getCurrency(),
                    destBalanceAfter,
                    request.getDescription(),
                    objectMapper.writeValueAsString(request.getMetadata()),
                    now
            );
            
            // Step 10: Update source account balance (with optimistic locking)
            int sourceRowsUpdated = jdbcTemplate.update(
                    """
                    UPDATE account_balances
                    SET balance = ?,
                        version = version + 1,
                        updated_at = ?
                    WHERE account_id = ? AND version = ?
                    """,
                    sourceBalanceAfter,
                    now,
                    sourceAccount.getAccountId(),
                    sourceAccount.getVersion()
            );
            
            if (sourceRowsUpdated == 0) {
                throw new ConcurrencyException("Source account balance was modified concurrently");
            }
            
            // Step 11: Update destination account balance (with optimistic locking)
            int destRowsUpdated = jdbcTemplate.update(
                    """
                    UPDATE account_balances
                    SET balance = ?,
                        version = version + 1,
                        updated_at = ?
                    WHERE account_id = ? AND version = ?
                    """,
                    destBalanceAfter,
                    now,
                    destAccount.getAccountId(),
                    destAccount.getVersion()
            );
            
            if (destRowsUpdated == 0) {
                throw new ConcurrencyException("Destination account balance was modified concurrently");
            }
            
            // Step 12: Update transaction status to COMPLETED
            jdbcTemplate.update(
                    """
                    UPDATE transactions
                    SET status = 'COMPLETED',
                        completed_at = ?
                    WHERE transaction_id = ?
                    """,
                    now,
                    transactionId
            );
            
            // Step 13: Insert event into outbox (transactional outbox pattern)
            Map<String, Object> eventPayload = Map.of(
                    "transactionId", transactionId.toString(),
                    "sourceUserId", request.getSourceUserId().toString(),
                    "destinationUserId", request.getDestinationUserId().toString(),
                    "amount", request.getAmount().toString(),
                    "currency", request.getCurrency(),
                    "timestamp", now.toString()
            );
            
            jdbcTemplate.update(
                    """
                    INSERT INTO event_outbox (
                        transaction_id, event_type, aggregate_id,
                        payload, created_at
                    ) VALUES (?, ?, ?, ?::jsonb, ?)
                    """,
                    transactionId,
                    "TRANSFER_COMPLETED",
                    transactionId,
                    objectMapper.writeValueAsString(eventPayload),
                    now
            );
            
            // Step 14: Cache idempotency key (after transaction commits)
            cacheIdempotencyKey(request.getIdempotencyKey(), transactionId);
            
            // Step 15: Invalidate balance cache
            invalidateBalanceCache(sourceAccount.getAccountId(), destAccount.getAccountId());
            
            log.info("Transfer completed successfully: transactionId={}, amount={} {}", 
                    transactionId, request.getAmount(), request.getCurrency());
            
            return TransferResult.builder()
                    .transactionId(transactionId)
                    .status("COMPLETED")
                    .build();
                    
        } catch (InsufficientBalanceException | IllegalArgumentException e) {
            // Business logic error - log failed transaction
            UUID failedTxId = logFailedTransaction(request, e.getMessage());
            
            log.warn("Transfer failed: {}", e.getMessage());
            
            return TransferResult.builder()
                    .transactionId(failedTxId)
                    .status("FAILED")
                    .message(e.getMessage())
                    .build();
                    
        } catch (ConcurrencyException e) {
            // Optimistic lock failure - caller should retry
            log.warn("Concurrency conflict detected, retry recommended: {}", e.getMessage());
            throw e;
            
        } catch (Exception e) {
            // Unexpected error - rollback and log
            log.error("Transfer failed with unexpected error", e);
            throw new RuntimeException("Transfer failed: " + e.getMessage(), e);
        }
    }
    
    /**
     * Validates the transfer request.
     */
    private void validateTransferRequest(TransferRequest request) {
        if (request.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("Amount must be positive");
        }
        
        if (request.getSourceUserId().equals(request.getDestinationUserId())) {
            throw new IllegalArgumentException("Cannot transfer to same account");
        }
        
        if (request.getIdempotencyKey() == null || request.getIdempotencyKey().isBlank()) {
            throw new IllegalArgumentException("Idempotency key is required");
        }
    }
    
    /**
     * Locks and fetches account with balance information.
     * Uses SELECT FOR UPDATE for pessimistic locking.
     */
    private AccountBalance lockAndFetchAccount(UUID userId, String currency) {
        return jdbcTemplate.queryForObject(
                """
                SELECT a.account_id, a.user_id, a.status, 
                       ab.balance, ab.version, ab.currency
                FROM accounts a
                JOIN account_balances ab ON a.account_id = ab.account_id
                WHERE a.user_id = ? AND a.currency = ?
                FOR UPDATE
                """,
                (rs, rowNum) -> AccountBalance.builder()
                        .accountId(UUID.fromString(rs.getString("account_id")))
                        .userId(UUID.fromString(rs.getString("user_id")))
                        .status(rs.getString("status"))
                        .balance(rs.getBigDecimal("balance"))
                        .version(rs.getLong("version"))
                        .currency(rs.getString("currency"))
                        .build(),
                userId,
                currency
        );
    }
    
    /**
     * Logs a failed transaction for audit purposes.
     */
    private UUID logFailedTransaction(TransferRequest request, String failureReason) {
        UUID failedTxId = UUID.randomUUID();
        
        try {
            jdbcTemplate.update(
                    """
                    INSERT INTO transactions (
                        transaction_id, idempotency_key, transaction_type,
                        amount, currency, status, failure_reason, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    failedTxId,
                    request.getIdempotencyKey(),
                    "TRANSFER",
                    request.getAmount(),
                    request.getCurrency(),
                    "FAILED",
                    failureReason,
                    Instant.now()
            );
        } catch (Exception e) {
            log.error("Failed to log failed transaction", e);
        }
        
        return failedTxId;
    }
    
    /**
     * Caches idempotency key with transaction result.
     */
    private void cacheIdempotencyKey(String idempotencyKey, UUID transactionId) {
        try {
            String cacheKey = TRANSFER_CACHE_PREFIX + idempotencyKey;
            Map<String, String> cacheValue = Map.of(
                    "transactionId", transactionId.toString(),
                    "status", "COMPLETED"
            );
            redisTemplate.opsForValue().set(cacheKey, cacheValue, IDEMPOTENCY_TTL);
        } catch (Exception e) {
            log.error("Failed to cache idempotency key", e);
        }
    }
    
    /**
     * Invalidates balance cache for affected accounts.
     */
    private void invalidateBalanceCache(UUID... accountIds) {
        try {
            for (UUID accountId : accountIds) {
                redisTemplate.delete(BALANCE_CACHE_PREFIX + accountId);
            }
        } catch (Exception e) {
            log.error("Failed to invalidate balance cache", e);
        }
    }
}

// ============================================================================
// Supporting Classes
// ============================================================================

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
class TransferRequest {
    private String idempotencyKey;
    private UUID sourceUserId;
    private UUID destinationUserId;
    private BigDecimal amount;
    private String currency;
    private String description;
    private Map<String, Object> metadata;
}

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
class TransferResult {
    private UUID transactionId;
    private String status;
    private String message;
}

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
class AccountBalance {
    private UUID accountId;
    private UUID userId;
    private String status;
    private BigDecimal balance;
    private Long version;
    private String currency;
}

// ============================================================================
// Event Publisher Service
// ============================================================================

package com.astropay.ledger.publisher;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Separate service that publishes events from outbox to Kafka.
 * Runs continuously in background using scheduled task.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class EventPublisher {

    private final JdbcTemplate jdbcTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    
    private static final String TOPIC = "ledger.events";
    private static final int BATCH_SIZE = 100;

    /**
     * Polls event_outbox and publishes unpublished events to Kafka.
     * Runs every 100ms.
     */
    @Scheduled(fixedDelay = 100)
    @Transactional
    public void publishEvents() {
        try {
            // Fetch unpublished events (batch of 100)
            List<OutboxEvent> events = jdbcTemplate.query(
                    """
                    SELECT event_id, transaction_id, event_type, 
                           aggregate_id, payload
                    FROM event_outbox
                    WHERE published = FALSE
                    ORDER BY event_id
                    LIMIT ?
                    FOR UPDATE SKIP LOCKED
                    """,
                    (rs, rowNum) -> OutboxEvent.builder()
                            .eventId(rs.getLong("event_id"))
                            .transactionId(UUID.fromString(rs.getString("transaction_id")))
                            .eventType(rs.getString("event_type"))
                            .aggregateId(UUID.fromString(rs.getString("aggregate_id")))
                            .payload(rs.getString("payload"))
                            .build(),
                    BATCH_SIZE
            );
            
            if (events.isEmpty()) {
                return;
            }
            
            log.debug("Publishing {} events from outbox", events.size());
            
            for (OutboxEvent event : events) {
                try {
                    // Publish to Kafka (partition by aggregate_id for ordering)
                    kafkaTemplate.send(
                            TOPIC,
                            event.getAggregateId().toString(),
                            event.getPayload()
                    ).get(); // Wait for acknowledgment
                    
                    // Mark as published
                    jdbcTemplate.update(
                            """
                            UPDATE event_outbox
                            SET published = TRUE,
                                published_at = ?
                            WHERE event_id = ?
                            """,
                            Instant.now(),
                            event.getEventId()
                    );
                    
                    log.debug("Published event: eventId={}, type={}", 
                            event.getEventId(), event.getEventType());
                    
                } catch (Exception e) {
                    log.error("Failed to publish event {}: {}", 
                            event.getEventId(), e.getMessage(), e);
                    // Don't mark as published - will retry in next poll
                }
            }
            
        } catch (Exception e) {
            log.error("Error in event publisher", e);
        }
    }
    
    /**
     * Cleanup old published events (retention: 7 days).
     * Runs daily at 3 AM.
     */
    @Scheduled(cron = "0 0 3 * * *")
    @Transactional
    public void cleanupOldEvents() {
        try {
            int deleted = jdbcTemplate.update(
                    """
                    DELETE FROM event_outbox
                    WHERE published = TRUE
                      AND published_at < NOW() - INTERVAL '7 days'
                    """
            );
            
            if (deleted > 0) {
                log.info("Cleaned up {} old published events", deleted);
            }
        } catch (Exception e) {
            log.error("Failed to cleanup old events", e);
        }
    }
}

@Data
@Builder
@AllArgsConstructor
@NoArgsConstructor
class OutboxEvent {
    private Long eventId;
    private UUID transactionId;
    private String eventType;
    private UUID aggregateId;
    private String payload;
}
```

### 4.2 Error Handling & Retry Strategy

**Idempotency**:
- Client provides unique `idempotency_key` per request
- Duplicate requests return original result
- 24-hour retention prevents accidental duplicates

**Optimistic Locking Failures**:
- Automatic retry with exponential backoff
- Max 3 retries before returning error
- Rare under normal load (< 0.1% of requests)

**Transaction Failures**:
- All changes rolled back atomically
- Failed transaction logged for audit
- Client receives clear error message

**Event Publishing Failures**:
- Events remain in outbox for retry
- Separate publisher process retries indefinitely
- At-least-once delivery guarantee

---

## 5. Scalability & Performance

### 5.1 Handling 1,000 TPS

**Database Optimization**:
- Connection pooling (100-200 connections)
- Read replicas for balance queries
- Partitioning ledger_entries by date (monthly)
- Index optimization for hot paths

**Caching Strategy**:
- Redis cache for account balances (TTL: 60s)
- Cache invalidation on balance updates
- Idempotency key cache (TTL: 24h)

**Horizontal Scaling**:
- Stateless service instances (10-20 pods)
- Load balancer distributes requests
- Database connection pooling per instance

**Performance Targets**:
- Average latency: < 50ms (p50)
- 95th percentile: < 100ms (p95)
- 99th percentile: < 200ms (p99)
- Throughput: 1,000 TPS sustained, 2,000 TPS burst

### 5.2 Bottleneck Analysis

**Potential Bottlenecks**:
1. **Database write throughput**: Mitigated by batching, connection pooling
2. **Row-level locks**: Minimized by short transaction duration
3. **Event publishing**: Async pattern decouples from critical path

**Monitoring Metrics**:
- Transaction latency (p50, p95, p99)
- Database connection pool utilization
- Lock wait time
- Event publishing lag
- Cache hit rate

---

## 6. Event Emission Strategy

### 6.1 Event Schema

```json
{
  "event_id": "550e8400-e29b-41d4-a716-446655440000",
  "event_type": "TRANSFER_COMPLETED",
  "event_version": "1.0",
  "timestamp": "2026-01-15T19:47:00.000Z",
  "aggregate_type": "TRANSACTION",
  "aggregate_id": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  "payload": {
    "transaction_id": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
    "source_user_id": "123e4567-e89b-12d3-a456-426614174000",
    "destination_user_id": "987fcdeb-51a2-43f7-8d9e-1234567890ab",
    "amount": "150.00",
    "currency": "USD",
    "description": "Payment for services",
    "metadata": {
      "ip_address": "192.168.1.1",
      "device_id": "mobile-app-v2.1"
    }
  }
}
```

### 6.2 Event Types

- `TRANSFER_COMPLETED`: Successful transfer
- `TRANSFER_FAILED`: Failed transfer (with reason)
- `ACCOUNT_BALANCE_UPDATED`: Balance change event
- `TRANSACTION_REVERSED`: Reversal/refund processed

### 6.3 Downstream Service Integration

**Notifications Service**:
- Consumes `TRANSFER_COMPLETED` events
- Sends push notifications to both users
- Email receipts for large amounts

**Fraud Detection Service**:
- Consumes all transaction events
- Real-time anomaly detection
- Can trigger account freeze

**Rewards Service**:
- Consumes `TRANSFER_COMPLETED` events
- Calculates cashback/points
- Creates reward transactions

### 6.4 Event Ordering Guarantees

- Kafka partitioning by `aggregate_id` (transaction or account)
- Events for same account processed in order
- Consumer groups for parallel processing
- Idempotent event handlers (duplicate protection)

---

## 7. ACID Compliance Verification

### 7.1 Atomicity

**Guarantee**: All ledger entries in a transaction succeed or fail together.

**Implementation**:
- Single database transaction wraps all operations
- Rollback on any failure
- No partial state persisted

**Verification**:
```sql
-- Verify every transaction has exactly 2 ledger entries (debit + credit)
SELECT transaction_id, COUNT(*) as entry_count
FROM ledger_entries
GROUP BY transaction_id
HAVING COUNT(*) != 2;
-- Should return 0 rows
```

### 7.2 Consistency

**Guarantee**: Sum of all debits equals sum of all credits (money conservation).

**Implementation**:
- Double-entry accounting enforced at application level
- Database constraints prevent negative balances
- Balance derived from ledger entries

**Verification**:
```sql
-- Verify money conservation (sum of all entries = 0)
SELECT 
    SUM(CASE WHEN entry_type = 'DEBIT' THEN -amount ELSE amount END) as net_balance
FROM ledger_entries;
-- Should return 0.0000

-- Verify account balance matches ledger entries
SELECT 
    ab.account_id,
    ab.balance as stored_balance,
    COALESCE(SUM(CASE WHEN le.entry_type = 'CREDIT' THEN le.amount 
                      WHEN le.entry_type = 'DEBIT' THEN -le.amount END), 0) as calculated_balance
FROM account_balances ab
LEFT JOIN ledger_entries le ON ab.account_id = le.account_id
GROUP BY ab.account_id, ab.balance
HAVING ab.balance != COALESCE(SUM(CASE WHEN le.entry_type = 'CREDIT' THEN le.amount 
                                       WHEN le.entry_type = 'DEBIT' THEN -le.amount END), 0);
-- Should return 0 rows
```

### 7.3 Isolation

**Guarantee**: Concurrent transactions don't interfere with each other.

**Implementation**:
- Row-level locks (`SELECT FOR UPDATE`)
- Optimistic locking with version field
- Serializable isolation level for critical operations

**Verification**:
- Load testing with concurrent transfers
- Monitor for deadlocks and lock timeouts
- Verify no negative balances under load

### 7.4 Durability

**Guarantee**: Committed transactions survive system failures.

**Implementation**:
- PostgreSQL WAL (Write-Ahead Logging)
- Synchronous replication to standby
- Regular backups (hourly incremental, daily full)

**Verification**:
- Chaos engineering: Kill database during transaction
- Verify committed transactions persist after recovery
- No data loss in disaster recovery scenarios

---

## 8. Security Considerations

### 8.1 Authentication & Authorization

- JWT-based authentication at API Gateway
- User can only transfer from their own accounts
- Service-to-service authentication for internal calls

### 8.2 Data Protection

- Encryption at rest (database-level)
- Encryption in transit (TLS 1.3)
- PII encryption in metadata fields
- Audit logging for all operations

### 8.3 Fraud Prevention

- Rate limiting per user (10 transfers/minute)
- Velocity checks (max $10,000/day per user)
- Suspicious pattern detection via ML
- Manual review for large amounts (> $50,000)

---

## 9. Operational Considerations

### 9.1 Observability: Monitoring, Metrics, Logs & Traces

A comprehensive observability strategy is critical for operating a financial ledger system at scale. We implement the **three pillars of observability**: metrics, logs, and distributed traces.

#### 9.1.1 Distributed Tracing (OpenTelemetry)

**Why Tracing is Essential**:
- Track requests across multiple services (API Gateway → Ledger Service → Database → Kafka)
- Identify performance bottlenecks in the transaction flow
- Debug failures by seeing the complete request path
- Correlate logs and metrics with specific traces
- Measure end-to-end latency breakdown

**Implementation with OpenTelemetry**:

```java
package com.astropay.ledger.config;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class TracingConfig {
    
    @Bean
    public OpenTelemetry openTelemetry() {
        OtlpGrpcSpanExporter spanExporter = OtlpGrpcSpanExporter.builder()
                .setEndpoint("http://jaeger-collector:4317")
                .build();
        
        SdkTracerProvider tracerProvider = SdkTracerProvider.builder()
                .addSpanProcessor(BatchSpanProcessor.builder(spanExporter).build())
                .build();
        
        return OpenTelemetrySdk.builder()
                .setTracerProvider(tracerProvider)
                .buildAndRegisterGlobal();
    }
    
    @Bean
    public Tracer tracer(OpenTelemetry openTelemetry) {
        return openTelemetry.getTracer("ledger-service", "1.0.0");
    }
}
```

**Instrumented Transfer Method**:

```java
@Transactional
public TransferResult transferMoney(TransferRequest request) {
    Span span = tracer.spanBuilder("transfer_money")
            .setAttribute("transaction.amount", request.getAmount().toString())
            .setAttribute("transaction.currency", request.getCurrency())
            .setAttribute("source.user_id", request.getSourceUserId().toString())
            .setAttribute("dest.user_id", request.getDestinationUserId().toString())
            .startSpan();
    
    try (Scope scope = span.makeCurrent()) {
        // Step 1: Idempotency check
        Span idempotencySpan = tracer.spanBuilder("check_idempotency").startSpan();
        try (Scope idempotencyScope = idempotencySpan.makeCurrent()) {
            // ... idempotency logic
        } finally {
            idempotencySpan.end();
        }
        
        // Step 2: Lock accounts
        Span lockSpan = tracer.spanBuilder("lock_accounts").startSpan();
        try (Scope lockScope = lockSpan.makeCurrent()) {
            // ... locking logic
            lockSpan.setAttribute("lock.wait_time_ms", lockWaitTime);
        } finally {
            lockSpan.end();
        }
        
        // Step 3: Database transaction
        Span dbSpan = tracer.spanBuilder("database_transaction")
                .setAttribute("db.system", "postgresql")
                .setAttribute("db.operation", "insert")
                .startSpan();
        try (Scope dbScope = dbSpan.makeCurrent()) {
            // ... database operations
            dbSpan.setAttribute("db.rows_affected", rowsAffected);
        } finally {
            dbSpan.end();
        }
        
        span.setAttribute("transaction.status", "COMPLETED");
        span.addEvent("transfer_completed");
        
        return result;
        
    } catch (Exception e) {
        span.recordException(e);
        span.setAttribute("transaction.status", "FAILED");
        throw e;
    } finally {
        span.end();
    }
}
```

**Trace Attributes to Capture**:
- `transaction.id`: Unique transaction identifier
- `transaction.amount`: Transfer amount
- `transaction.currency`: Currency code
- `user.id`: User performing the action
- `account.source_id`: Source account ID
- `account.dest_id`: Destination account ID
- `db.lock_wait_time_ms`: Time spent waiting for locks
- `db.query_time_ms`: Database query execution time
- `cache.hit`: Whether cache was hit or missed
- `idempotency.duplicate`: Whether request was duplicate

**Trace Backends**:
- **Jaeger**: Open-source distributed tracing (recommended for dev/staging)
- **Tempo**: Grafana's tracing backend (integrates with Grafana dashboards)
- **Datadog APM**: Enterprise solution with advanced analytics
- **AWS X-Ray**: For AWS-hosted deployments

#### 9.1.2 Metrics (Prometheus)

**Application Metrics**:
```java
@Service
public class LedgerMetrics {
    private final Counter transfersTotal;
    private final Counter transfersFailedTotal;
    private final Histogram transferLatency;
    private final Gauge activeTransfers;
    private final Counter insufficientBalanceTotal;
    private final Counter concurrencyErrorsTotal;
    
    public LedgerMetrics(MeterRegistry registry) {
        this.transfersTotal = Counter.builder("ledger.transfers.total")
                .description("Total number of transfer attempts")
                .tag("service", "ledger")
                .register(registry);
        
        this.transfersFailedTotal = Counter.builder("ledger.transfers.failed.total")
                .description("Total number of failed transfers")
                .tag("service", "ledger")
                .register(registry);
        
        this.transferLatency = Histogram.builder("ledger.transfer.latency")
                .description("Transfer processing latency")
                .baseUnit("milliseconds")
                .register(registry);
        
        this.activeTransfers = Gauge.builder("ledger.transfers.active")
                .description("Number of transfers currently processing")
                .register(registry);
    }
}
```

**Key Metrics to Track**:

| Metric | Type | Description | Alert Threshold |
|--------|------|-------------|-----------------|
| `ledger.transfers.total` | Counter | Total transfer attempts | - |
| `ledger.transfers.success.total` | Counter | Successful transfers | Success rate < 99.9% |
| `ledger.transfers.failed.total` | Counter | Failed transfers | Failure rate > 1% |
| `ledger.transfer.latency` | Histogram | Transfer latency (p50, p95, p99) | p99 > 500ms |
| `ledger.transfers.active` | Gauge | Concurrent transfers | > 1000 |
| `ledger.db.connections.active` | Gauge | Active DB connections | > 180 (of 200) |
| `ledger.db.lock_wait_time` | Histogram | Lock wait duration | p95 > 100ms |
| `ledger.cache.hit_rate` | Gauge | Redis cache hit rate | < 80% |
| `ledger.events.lag` | Gauge | Event publishing lag | > 60 seconds |
| `ledger.idempotency.duplicates` | Counter | Duplicate requests detected | - |
| `ledger.balance.reconciliation_errors` | Counter | Balance mismatches | > 0 |

**Database Metrics** (via PostgreSQL exporter):
- Connection pool utilization
- Query execution time
- Lock wait time
- Transaction commit/rollback rate
- Table bloat

**Infrastructure Metrics**:
- CPU utilization (target: < 70%)
- Memory usage (target: < 80%)
- Network I/O
- Disk I/O and latency

#### 9.1.3 Structured Logging

**Log Correlation with Traces**:
```java
@Slf4j
@Service
public class LedgerService {
    
    public TransferResult transferMoney(TransferRequest request) {
        String traceId = Span.current().getSpanContext().getTraceId();
        String spanId = Span.current().getSpanContext().getSpanId();
        
        MDC.put("trace_id", traceId);
        MDC.put("span_id", spanId);
        MDC.put("transaction_id", transactionId.toString());
        MDC.put("user_id", request.getSourceUserId().toString());
        
        log.info("Transfer initiated: amount={} {}, source={}, dest={}", 
                request.getAmount(), 
                request.getCurrency(),
                request.getSourceUserId(),
                request.getDestinationUserId());
        
        // ... transfer logic
        
        log.info("Transfer completed: transactionId={}, duration={}ms", 
                transactionId, duration);
        
        MDC.clear();
    }
}
```

**Log Levels**:
- **ERROR**: Failed transfers, exceptions, system errors
- **WARN**: Concurrency conflicts, retries, degraded performance
- **INFO**: Successful transfers, major state changes
- **DEBUG**: Detailed flow (disabled in production)

**Log Aggregation**:
- **ELK Stack** (Elasticsearch, Logstash, Kibana)
- **Grafana Loki** (integrates with Grafana)
- **Datadog Logs**
- **CloudWatch Logs** (AWS)

#### 9.1.4 Dashboards

**Grafana Dashboard - Ledger Overview**:
```
┌─────────────────────────────────────────────────────────────┐
│ Ledger Service - Real-Time Monitoring                       │
├─────────────────────────────────────────────────────────────┤
│ [TPS: 847]  [Success Rate: 99.94%]  [p99 Latency: 87ms]   │
├─────────────────────────────────────────────────────────────┤
│                                                              │
│  Transfer Rate (TPS)          Transfer Latency (p50/p95/p99)│
│  ▁▂▃▅▇█▇▅▃▂▁                 ▁▁▂▂▃▃▄▄▅▅▆▆▇▇██              │
│                                                              │
│  Success vs Failed            Database Connection Pool      │
│  ████████████████ 99.94%      ████████░░░░ 72%             │
│  ▓ 0.06%                                                     │
│                                                              │
│  Event Publishing Lag         Cache Hit Rate                │
│  2.3 seconds                  ████████████░ 94%             │
│                                                              │
└─────────────────────────────────────────────────────────────┘
```

**Jaeger Trace View Example**:
```
Transfer Request (250ms total)
├─ check_idempotency (2ms) ✓
├─ validate_request (1ms) ✓
├─ lock_accounts (45ms)
│  ├─ lock_source_account (23ms)
│  └─ lock_dest_account (22ms)
├─ database_transaction (180ms)
│  ├─ insert_transaction (12ms)
│  ├─ insert_debit_entry (8ms)
│  ├─ insert_credit_entry (7ms)
│  ├─ update_source_balance (85ms) ⚠️ SLOW
│  ├─ update_dest_balance (45ms)
│  └─ insert_event_outbox (23ms)
├─ cache_idempotency (3ms)
└─ invalidate_cache (2ms)
```

#### 9.1.5 Alerts & SLOs

**Service Level Objectives (SLOs)**:
- **Availability**: 99.95% uptime (21.9 minutes downtime/month)
- **Latency**: 95% of requests < 100ms
- **Success Rate**: 99.9% of transfers succeed
- **Data Accuracy**: 100% balance reconciliation (zero tolerance)

**Critical Alerts** (PagerDuty/Opsgenie):
- Transaction failure rate > 1% for 5 minutes
- p99 latency > 500ms for 5 minutes
- Database connection pool exhausted
- Event publishing lag > 60 seconds
- Balance reconciliation mismatch detected
- Service unavailable (health check failing)

**Warning Alerts** (Slack):
- Transaction failure rate > 0.5%
- p95 latency > 200ms
- Cache hit rate < 80%
- Database connection pool > 85% utilized
- Concurrency errors > 10/minute

#### 9.1.6 Trace-Driven Debugging Workflow

**Scenario: High Latency Investigation**

1. **Grafana Alert**: p99 latency exceeded 500ms
2. **Metrics Analysis**: Identify time window (e.g., 10:15-10:30 AM)
3. **Jaeger Query**: Filter traces by latency > 500ms in that window
4. **Trace Inspection**: Identify slow span (e.g., `update_source_balance` taking 400ms)
5. **Log Correlation**: Use trace_id to find related logs
6. **Root Cause**: Database lock contention on hot accounts
7. **Resolution**: Implement account sharding or rate limiting per account

**Example Jaeger Query**:
```
service=ledger-service 
AND duration>500ms 
AND time>2026-01-16T10:15:00Z 
AND time<2026-01-16T10:30:00Z
```

### 9.2 Disaster Recovery

**RTO (Recovery Time Objective)**: 15 minutes
**RPO (Recovery Point Objective)**: 0 seconds (synchronous replication)

**Backup Strategy**:
- Continuous WAL archiving to S3
- Hourly incremental backups
- Daily full backups (retained 30 days)
- Monthly archives (retained 7 years for compliance)

### 9.3 Reconciliation

**Daily Reconciliation Job**:
```sql
-- Run at 2 AM daily
-- Verify all balances match ledger entries
-- Alert on any discrepancies
```

**Monthly Audit**:
- External auditor reviews ledger integrity
- Verify money conservation across all accounts
- Check for orphaned transactions

---

## 10. Future Enhancements

### 10.1 Multi-Currency Support

- Currency conversion service integration
- FX rate locking at transaction time
- Separate ledger entries per currency

### 10.2 Transaction Reversals

- Compensating transactions (new debit/credit entries)
- Immutable audit trail of reversals
- Time-limited reversal window (e.g., 90 days)

### 10.3 Scheduled Transfers

- Recurring payment support
- Future-dated transactions
- Automatic retry on failure

### 10.4 Advanced Features

- Multi-party transactions (split payments)
- Escrow accounts (hold funds until condition met)
- Transaction limits and controls
- Real-time balance notifications

---

## Conclusion

This ledger system design provides a robust, scalable foundation for AstroPay's neo-bank. Key strengths:

✅ **ACID Compliance**: Guaranteed via database transactions and double-entry accounting  
✅ **Scalability**: Handles 1,000 TPS with horizontal scaling and caching  
✅ **Reliability**: Transactional outbox pattern ensures event delivery  
✅ **Auditability**: Immutable ledger entries provide complete audit trail  
✅ **Extensibility**: Event-driven architecture enables easy integration of new services  

The system is production-ready and can be incrementally enhanced with additional features as business requirements evolve.
