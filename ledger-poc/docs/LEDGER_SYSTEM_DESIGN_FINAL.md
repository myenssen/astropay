# The Double-Entry Ledger System Design

## 1. System Architecture Overview

### 1.1 Core Principles

**Double-Entry Accounting**: Every transaction creates two entries:
- **Debit**: Money leaving an account
- **Credit**: Money entering an account

**ACID Compliance**:
- **Atomicity**: All ledger entries in a transaction succeed or fail together
- **Consistency**: Account balances always reflect committed transactions
- **Isolation**: Concurrent transactions don't interfere with each other
- **Durability**: Committed transactions survive system failures

### 1.2 System Components

![System Architecture](architecture.png)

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
-- Accounts: User accounts
CREATE TABLE accounts (
    account_id UUID PRIMARY KEY,
    user_id UUID NOT NULL UNIQUE,
    currency VARCHAR(3) NOT NULL DEFAULT 'USD',
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Ledger Entries: Immutable double-entry transaction log
CREATE TABLE ledger_entries (
    entry_id BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL,
    account_id UUID NOT NULL REFERENCES accounts(account_id),
    entry_type VARCHAR(10) NOT NULL, -- 'DEBIT' or 'CREDIT'
    amount DECIMAL(19, 4) NOT NULL,
    balance_after DECIMAL(19, 4) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    
    INDEX idx_transaction_id (transaction_id),
    INDEX idx_account_id (account_id)
);

-- Transactions: High-level transaction metadata
CREATE TABLE transactions (
    transaction_id UUID PRIMARY KEY,
    idempotency_key VARCHAR(255) UNIQUE NOT NULL,
    source_account_id UUID NOT NULL REFERENCES accounts(account_id),
    destination_account_id UUID NOT NULL REFERENCES accounts(account_id),
    amount DECIMAL(19, 4) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(20) NOT NULL, -- 'PENDING', 'COMPLETED', 'FAILED'
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Account Balances: Optimized for fast queries
CREATE TABLE account_balances (
    account_id UUID PRIMARY KEY REFERENCES accounts(account_id),
    balance DECIMAL(19, 4) NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 0, -- Optimistic locking
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    
    CONSTRAINT positive_balance CHECK (balance >= 0)
);

-- Event Outbox: Transactional outbox pattern
CREATE TABLE event_outbox (
    event_id BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL,
    published BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    
    INDEX idx_published (published, created_at)
);
```

### 2.2 Key Design Principles

**Double-Entry Ledger**: Every transaction creates exactly 2 entries (DEBIT + CREDIT) ensuring money conservation

**Immutable Log**: Ledger entries are never modified or deleted - provides complete audit trail

**Optimistic Locking**: Version field in balances prevents concurrent update conflicts

**Transactional Outbox**: Events stored in same transaction as ledger entries, published asynchronously

**Idempotency**: Unique key prevents duplicate processing of same request

---

## 3. Transaction Flow

### 3.1 Internal Transfer Sequence

![Transaction Flow Sequence](secuence.png)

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
@Service
@Transactional
public class LedgerService {
    
    private final JdbcTemplate db;
    private final RedisTemplate redis;
    
    /**
     * Transfers money between two users using double-entry accounting.
     * Ensures ACID compliance and idempotency.
     */
    public TransferResult transferMoney(TransferRequest request) {
        
        // 1. Check idempotency (prevent duplicates)
        if (redis.hasKey("transfer:" + request.getIdempotencyKey())) {
            return getCachedResult(request.getIdempotencyKey());
        }
        
        // 2. Lock accounts and validate
        Account source = db.queryForObject(
            "SELECT * FROM accounts a JOIN account_balances b ON a.account_id = b.account_id " +
            "WHERE a.user_id = ? FOR UPDATE",
            accountMapper, request.getSourceUserId()
        );
        
        Account dest = db.queryForObject(
            "SELECT * FROM accounts a JOIN account_balances b ON a.account_id = b.account_id " +
            "WHERE a.user_id = ? FOR UPDATE",
            accountMapper, request.getDestUserId()
        );
        
        if (source.balance < request.getAmount()) {
            throw new InsufficientBalanceException();
        }
        
        // 3. Create transaction record
        UUID txId = UUID.randomUUID();
        db.update(
            "INSERT INTO transactions (transaction_id, idempotency_key, source_account_id, " +
            "destination_account_id, amount, currency, status) VALUES (?, ?, ?, ?, ?, ?, 'PENDING')",
            txId, request.getIdempotencyKey(), source.id, dest.id, 
            request.getAmount(), request.getCurrency()
        );
        
        // 4. Create double-entry ledger entries
        BigDecimal sourceBalanceAfter = source.balance.subtract(request.getAmount());
        BigDecimal destBalanceAfter = dest.balance.add(request.getAmount());
        
        // DEBIT entry (money leaving source)
        db.update(
            "INSERT INTO ledger_entries (transaction_id, account_id, entry_type, amount, balance_after) " +
            "VALUES (?, ?, 'DEBIT', ?, ?)",
            txId, source.id, request.getAmount(), sourceBalanceAfter
        );
        
        // CREDIT entry (money entering destination)
        db.update(
            "INSERT INTO ledger_entries (transaction_id, account_id, entry_type, amount, balance_after) " +
            "VALUES (?, ?, 'CREDIT', ?, ?)",
            txId, dest.id, request.getAmount(), destBalanceAfter
        );
        
        // 5. Update balances with optimistic locking
        int updated = db.update(
            "UPDATE account_balances SET balance = ?, version = version + 1 " +
            "WHERE account_id = ? AND version = ?",
            sourceBalanceAfter, source.id, source.version
        );
        if (updated == 0) throw new ConcurrencyException();
        
        updated = db.update(
            "UPDATE account_balances SET balance = ?, version = version + 1 " +
            "WHERE account_id = ? AND version = ?",
            destBalanceAfter, dest.id, dest.version
        );
        if (updated == 0) throw new ConcurrencyException();
        
        // 6. Mark transaction as completed
        db.update("UPDATE transactions SET status = 'COMPLETED' WHERE transaction_id = ?", txId);
        
        // 7. Insert event to outbox (for async publishing to Kafka)
        db.update(
            "INSERT INTO event_outbox (transaction_id, event_type, payload) " +
            "VALUES (?, 'TRANSFER_COMPLETED', ?::jsonb)",
            txId, createEventPayload(txId, request)
        );
        
        // 8. Cache result for idempotency
        redis.set("transfer:" + request.getIdempotencyKey(), txId, 24, TimeUnit.HOURS);
        
        return new TransferResult(txId, "COMPLETED");
    }
    
    private String createEventPayload(UUID txId, TransferRequest request) {
        return String.format("""
            {
                "event_type": "TRANSFER_COMPLETED",
                "transaction_id": "%s",
                "source_user_id": "%s",
                "destination_user_id": "%s",
                "amount": "%s",
                "currency": "%s",
                "timestamp": "%s"
            }
            """,
            txId,
            request.getSourceUserId(),
            request.getDestUserId(),
            request.getAmount(),
            request.getCurrency(),
            Instant.now()
        );
    }
}

// Event Publisher: Async background service
@Service
public class EventPublisher {
    
    private final JdbcTemplate db;
    private final KafkaTemplate kafka;
    
    @Scheduled(fixedDelay = 100) // Poll every 100ms
    @Transactional
    public void publishEvents() {
        List<Event> events = db.query(
            "SELECT * FROM event_outbox WHERE published = FALSE LIMIT 100 FOR UPDATE SKIP LOCKED",
            eventMapper
        );
        
        for (Event event : events) {
            try {
                kafka.send("ledger.events", event.transactionId.toString(), event.payload)
                     .get();
                
                db.update("UPDATE event_outbox SET published = TRUE WHERE event_id = ?", event.id);
                
            } catch (Exception e) {
                log.error("Failed to publish event {}, will retry", event.id, e);
            }
        }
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

## 6. Event Emission Strategy

### 6.1 Event Schema

```json
{
  "event_type": "TRANSFER_COMPLETED",
  "transaction_id": "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  "source_user_id": "123e4567-e89b-12d3-a456-426614174000",
  "destination_user_id": "987fcdeb-51a2-43f7-8d9e-1234567890ab",
  "amount": "150.00",
  "currency": "USD",
  "timestamp": "2026-01-15T19:47:00.000Z"
}
```

**Event Types**: `TRANSFER_COMPLETED`, `TRANSFER_FAILED`

**Downstream Consumers**: Notifications Service, Fraud Detection, Rewards Service

---

## 7. ACID Compliance Verification

### 7.1 Atomicity

**Guarantee**: All ledger entries in a transaction succeed or fail together.

**Implementation**:
- Single database transaction wraps all operations
- Rollback on any failure
- No partial state persisted

### 7.2 Consistency

**Guarantee**: Sum of all debits equals sum of all credits (money conservation).

**Implementation**:
- Double-entry accounting enforced at application level
- Database constraints prevent negative balances
- Balance derived from ledger entries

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
- Synchronous replication to standby
- Regular backups (hourly incremental, daily full)

---

## 8. Security Considerations

### 8.1 Authentication & Authorization

- JWT-based authentication at API Gateway
- Service-to-service authentication for internal calls

### 8.2 Data Protection

- Encryption at rest (database-level)
- Encryption in transit (TLS)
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

#### 9.2 Distributed Tracing (OpenTelemetry)

- Track requests across multiple services (API Gateway → Ledger Service → Database → Kafka)
- Identify performance bottlenecks in the transaction flow
- Debug failures by seeing the complete request path
- Correlate logs and metrics with specific traces
- Measure end-to-end latency breakdown
