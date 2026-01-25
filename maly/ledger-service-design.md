# AstroPay Ledger Service - Design Document

## Executive Summary

This document outlines the design of a double-entry ledger system capable of handling 1,000 TPS with ACID guarantees for internal money transfers.

---

## 1. System Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        API Gateway / Load Balancer               │
└───────────────────────────────┬─────────────────────────────────┘
                                │
                ┌───────────────┴───────────────┐
                │                               │
        ┌───────▼────────┐             ┌───────▼────────┐
        │  Ledger API    │             │  Ledger API    │
        │  Service #1    │             │  Service #2    │
        └───────┬────────┘             └───────┬────────┘
                │                               │
                └───────────────┬───────────────┘
                                │
                    ┌───────────▼────────────┐
                    │   PostgreSQL Cluster   │
                    │   (Primary + Replicas) │
                    │                        │
                    │  - accounts            │
                    │  - transactions        │
                    │  - ledger_entries      │
                    │  - event_outbox        │
                    └───────────┬────────────┘
                                │
                    ┌───────────▼────────────┐
                    │  Event Publisher       │
                    │  (Outbox Processor)    │
                    └───────────┬────────────┘
                                │
                    ┌───────────▼────────────┐
                    │   Message Broker       │
                    │   (Kafka/RabbitMQ)     │
                    └───────────┬────────────┘
                                │
        ┌───────────────────────┼───────────────────────┐
        │                       │                       │
┌───────▼────────┐    ┌────────▼────────┐    ┌────────▼────────┐
│ Notifications  │    │ Fraud Detection │    │    Rewards      │
│    Service     │    │    Service      │    │    Service      │
└────────────────┘    └─────────────────┘    └─────────────────┘
```

### Key Components:

1. **Ledger API Service**: Stateless service handling transfer requests
2. **PostgreSQL Cluster**: Primary database ensuring ACID properties
3. **Event Publisher**: Polls outbox table and publishes to message broker
4. **Message Broker**: Distributes events to downstream services

---

## 2. Database Schema

### 2.1 Accounts Table
```sql
CREATE TABLE accounts (
    account_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    account_type VARCHAR(50) NOT NULL, -- 'USER_WALLET', 'SYSTEM_RESERVE', etc.
    currency_code CHAR(3) NOT NULL, -- 'USD', 'EUR', 'BRL'
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE', -- 'ACTIVE', 'FROZEN', 'CLOSED'
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    version INT NOT NULL DEFAULT 1, -- For optimistic locking

    CONSTRAINT accounts_user_currency_unique UNIQUE(user_id, currency_code),
    CONSTRAINT accounts_status_check CHECK (status IN ('ACTIVE', 'FROZEN', 'CLOSED'))
);

CREATE INDEX idx_accounts_user_id ON accounts(user_id);
CREATE INDEX idx_accounts_status ON accounts(status) WHERE status = 'ACTIVE';
```

### 2.2 Transactions Table
```sql
CREATE TABLE transactions (
    transaction_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key VARCHAR(255) UNIQUE NOT NULL, -- For duplicate prevention
    transaction_type VARCHAR(50) NOT NULL, -- 'INTERNAL_TRANSFER', 'DEPOSIT', 'WITHDRAWAL'
    amount DECIMAL(19, 4) NOT NULL, -- Supports up to 999 trillion with 4 decimal places
    currency_code CHAR(3) NOT NULL,
    status VARCHAR(20) NOT NULL, -- 'PENDING', 'COMPLETED', 'FAILED', 'REVERSED'
    source_account_id UUID NOT NULL,
    destination_account_id UUID NOT NULL,
    description TEXT,
    metadata JSONB, -- Store additional context (IP, device, etc.)
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,

    CONSTRAINT txn_amount_positive CHECK (amount > 0),
    CONSTRAINT txn_different_accounts CHECK (source_account_id != destination_account_id),
    CONSTRAINT txn_status_check CHECK (status IN ('PENDING', 'COMPLETED', 'FAILED', 'REVERSED')),

    FOREIGN KEY (source_account_id) REFERENCES accounts(account_id),
    FOREIGN KEY (destination_account_id) REFERENCES accounts(account_id)
);

CREATE INDEX idx_transactions_source ON transactions(source_account_id, created_at DESC);
CREATE INDEX idx_transactions_destination ON transactions(destination_account_id, created_at DESC);
CREATE INDEX idx_transactions_idempotency ON transactions(idempotency_key);
CREATE INDEX idx_transactions_created_at ON transactions(created_at DESC);
```

### 2.3 Ledger Entries Table (Double-Entry Core)
```sql
CREATE TABLE ledger_entries (
    entry_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_id UUID NOT NULL,
    account_id UUID NOT NULL,
    entry_type VARCHAR(10) NOT NULL, -- 'DEBIT' or 'CREDIT'
    amount DECIMAL(19, 4) NOT NULL,
    currency_code CHAR(3) NOT NULL,
    balance_after DECIMAL(19, 4) NOT NULL, -- Snapshot of balance after this entry
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT ledger_amount_positive CHECK (amount > 0),
    CONSTRAINT ledger_entry_type_check CHECK (entry_type IN ('DEBIT', 'CREDIT')),

    FOREIGN KEY (transaction_id) REFERENCES transactions(transaction_id),
    FOREIGN KEY (account_id) REFERENCES accounts(account_id)
);

CREATE INDEX idx_ledger_transaction ON ledger_entries(transaction_id);
CREATE INDEX idx_ledger_account ON ledger_entries(account_id, created_at DESC);
CREATE INDEX idx_ledger_created_at ON ledger_entries(created_at DESC);
```

### 2.4 Event Outbox Table (Transactional Outbox Pattern)
```sql
CREATE TABLE event_outbox (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type VARCHAR(50) NOT NULL, -- 'TRANSACTION'
    aggregate_id UUID NOT NULL, -- transaction_id
    event_type VARCHAR(100) NOT NULL, -- 'TRANSFER_COMPLETED', 'TRANSFER_FAILED'
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING', -- 'PENDING', 'PROCESSED', 'FAILED'
    retry_count INT NOT NULL DEFAULT 0,

    CONSTRAINT outbox_status_check CHECK (status IN ('PENDING', 'PROCESSED', 'FAILED'))
);

CREATE INDEX idx_outbox_status ON event_outbox(status, created_at) WHERE status = 'PENDING';
CREATE INDEX idx_outbox_aggregate ON event_outbox(aggregate_type, aggregate_id);
```

### 2.5 Database Constraints for ACID Compliance

```sql
-- View to ensure double-entry bookkeeping is balanced per transaction
CREATE OR REPLACE VIEW transaction_balance_check AS
SELECT
    transaction_id,
    SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE 0 END) as total_debits,
    SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END) as total_credits,
    SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE -amount END) as balance
FROM ledger_entries
GROUP BY transaction_id;

-- Function to calculate current account balance
CREATE OR REPLACE FUNCTION get_account_balance(p_account_id UUID)
RETURNS DECIMAL(19, 4) AS $$
DECLARE
    balance DECIMAL(19, 4);
BEGIN
    SELECT COALESCE(
        SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE -amount END),
        0
    )
    INTO balance
    FROM ledger_entries
    WHERE account_id = p_account_id;

    RETURN balance;
END;
$$ LANGUAGE plpgsql STABLE;
```

---

## 3. Critical "Move Money" Function

### 3.1 Transfer Function Pseudo-code

```python
from decimal import Decimal
from typing import Optional
import uuid
from datetime import datetime

class TransferRequest:
    def __init__(self,
                 idempotency_key: str,
                 source_user_id: uuid.UUID,
                 destination_user_id: uuid.UUID,
                 amount: Decimal,
                 currency_code: str,
                 description: Optional[str] = None,
                 metadata: Optional[dict] = None):
        self.idempotency_key = idempotency_key
        self.source_user_id = source_user_id
        self.destination_user_id = destination_user_id
        self.amount = amount
        self.currency_code = currency_code
        self.description = description
        self.metadata = metadata

class TransferResult:
    def __init__(self, success: bool, transaction_id: Optional[uuid.UUID] = None, error: Optional[str] = None):
        self.success = success
        self.transaction_id = transaction_id
        self.error = error

def execute_internal_transfer(request: TransferRequest) -> TransferResult:
    """
    Execute an internal money transfer using double-entry bookkeeping.

    ACID Guarantees:
    - Atomicity: All operations in single DB transaction
    - Consistency: Double-entry ensures debits = credits
    - Isolation: SERIALIZABLE or SELECT FOR UPDATE prevents race conditions
    - Durability: PostgreSQL WAL ensures persistence
    """

    # Start database transaction with appropriate isolation level
    with database.transaction(isolation_level="SERIALIZABLE"):

        # STEP 1: Idempotency Check
        existing_txn = query(
            "SELECT transaction_id, status FROM transactions WHERE idempotency_key = ?",
            request.idempotency_key
        )

        if existing_txn:
            if existing_txn.status == 'COMPLETED':
                # Already processed successfully
                return TransferResult(success=True, transaction_id=existing_txn.transaction_id)
            elif existing_txn.status == 'PENDING':
                # Another request is processing, return conflict
                return TransferResult(success=False, error="TRANSACTION_IN_PROGRESS")
            else:
                # Previous attempt failed, continue to retry
                pass

        # STEP 2: Fetch and Lock Accounts (prevents concurrent modifications)
        source_account = query(
            """
            SELECT account_id, user_id, status, currency_code
            FROM accounts
            WHERE user_id = ? AND currency_code = ? AND status = 'ACTIVE'
            FOR UPDATE
            """,
            request.source_user_id, request.currency_code
        )

        destination_account = query(
            """
            SELECT account_id, user_id, status, currency_code
            FROM accounts
            WHERE user_id = ? AND currency_code = ? AND status = 'ACTIVE'
            FOR UPDATE
            """,
            request.destination_user_id, request.currency_code
        )

        # STEP 3: Validation
        if not source_account:
            return TransferResult(success=False, error="SOURCE_ACCOUNT_NOT_FOUND")

        if not destination_account:
            return TransferResult(success=False, error="DESTINATION_ACCOUNT_NOT_FOUND")

        if source_account.account_id == destination_account.account_id:
            return TransferResult(success=False, error="SAME_ACCOUNT_TRANSFER")

        if request.amount <= 0:
            return TransferResult(success=False, error="INVALID_AMOUNT")

        # STEP 4: Check Sufficient Balance
        current_balance = calculate_balance(source_account.account_id)

        if current_balance < request.amount:
            return TransferResult(success=False, error="INSUFFICIENT_FUNDS")

        # STEP 5: Create Transaction Record
        transaction_id = uuid.uuid4()
        execute(
            """
            INSERT INTO transactions (
                transaction_id, idempotency_key, transaction_type,
                amount, currency_code, status,
                source_account_id, destination_account_id,
                description, metadata, created_at
            ) VALUES (?, ?, 'INTERNAL_TRANSFER', ?, ?, 'PENDING', ?, ?, ?, ?, NOW())
            """,
            transaction_id, request.idempotency_key,
            request.amount, request.currency_code,
            source_account.account_id, destination_account.account_id,
            request.description, json_serialize(request.metadata)
        )

        # STEP 6: Create Ledger Entries (Double-Entry)

        # 6a. DEBIT source account (money leaving)
        new_source_balance = current_balance - request.amount
        debit_entry_id = uuid.uuid4()
        execute(
            """
            INSERT INTO ledger_entries (
                entry_id, transaction_id, account_id, entry_type,
                amount, currency_code, balance_after, created_at
            ) VALUES (?, ?, ?, 'DEBIT', ?, ?, ?, NOW())
            """,
            debit_entry_id, transaction_id, source_account.account_id,
            request.amount, request.currency_code, new_source_balance
        )

        # 6b. CREDIT destination account (money arriving)
        destination_balance = calculate_balance(destination_account.account_id)
        new_destination_balance = destination_balance + request.amount
        credit_entry_id = uuid.uuid4()
        execute(
            """
            INSERT INTO ledger_entries (
                entry_id, transaction_id, account_id, entry_type,
                amount, currency_code, balance_after, created_at
            ) VALUES (?, ?, ?, 'CREDIT', ?, ?, ?, NOW())
            """,
            credit_entry_id, transaction_id, destination_account.account_id,
            request.amount, request.currency_code, new_destination_balance
        )

        # STEP 7: Verify Double-Entry Balance (Sanity Check)
        balance_check = query(
            """
            SELECT
                SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE 0 END) as debits,
                SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END) as credits
            FROM ledger_entries
            WHERE transaction_id = ?
            """,
            transaction_id
        )

        if balance_check.debits != balance_check.credits:
            # This should NEVER happen due to our logic, but fail-safe
            raise IntegrityError("DOUBLE_ENTRY_IMBALANCE")

        # STEP 8: Mark Transaction as Completed
        execute(
            """
            UPDATE transactions
            SET status = 'COMPLETED', completed_at = NOW()
            WHERE transaction_id = ?
            """,
            transaction_id
        )

        # STEP 9: Insert Event into Outbox (Transactional Outbox Pattern)
        event_id = uuid.uuid4()
        event_payload = {
            "transaction_id": str(transaction_id),
            "source_user_id": str(request.source_user_id),
            "destination_user_id": str(request.destination_user_id),
            "amount": str(request.amount),
            "currency_code": request.currency_code,
            "timestamp": datetime.utcnow().isoformat(),
            "metadata": request.metadata
        }

        execute(
            """
            INSERT INTO event_outbox (
                event_id, aggregate_type, aggregate_id,
                event_type, payload, created_at, status
            ) VALUES (?, 'TRANSACTION', ?, 'TRANSFER_COMPLETED', ?, NOW(), 'PENDING')
            """,
            event_id, transaction_id, json_serialize(event_payload)
        )

        # COMMIT: All or nothing
        # If any step fails, entire transaction rolls back

    return TransferResult(success=True, transaction_id=transaction_id)


def calculate_balance(account_id: uuid.UUID) -> Decimal:
    """
    Calculate current account balance from ledger entries.
    Credits increase balance, debits decrease it.
    """
    result = query(
        """
        SELECT COALESCE(
            SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE -amount END),
            0
        ) as balance
        FROM ledger_entries
        WHERE account_id = ?
        """,
        account_id
    )
    return result.balance
```

### 3.2 Event Publisher (Separate Process)

```python
def event_publisher_worker():
    """
    Background worker that polls outbox table and publishes events.
    Runs independently from the main transaction flow.
    """
    while True:
        with database.transaction():
            # Fetch pending events (with lock to prevent duplicate processing)
            pending_events = query(
                """
                SELECT event_id, aggregate_type, aggregate_id, event_type, payload
                FROM event_outbox
                WHERE status = 'PENDING' AND retry_count < 5
                ORDER BY created_at ASC
                LIMIT 100
                FOR UPDATE SKIP LOCKED
                """
            )

            for event in pending_events:
                try:
                    # Publish to message broker (Kafka/RabbitMQ)
                    message_broker.publish(
                        topic=f"{event.aggregate_type}.{event.event_type}",
                        key=event.aggregate_id,
                        payload=event.payload
                    )

                    # Mark as processed
                    execute(
                        """
                        UPDATE event_outbox
                        SET status = 'PROCESSED', processed_at = NOW()
                        WHERE event_id = ?
                        """,
                        event.event_id
                    )

                except Exception as e:
                    # Increment retry count, will retry later
                    execute(
                        """
                        UPDATE event_outbox
                        SET retry_count = retry_count + 1
                        WHERE event_id = ?
                        """,
                        event.event_id
                    )
                    log_error(f"Failed to publish event {event.event_id}: {e}")

        time.sleep(0.1)  # Poll every 100ms
```

---

## 4. Design Decisions & Trade-offs

### 4.1 Why Double-Entry Bookkeeping?

**Decision**: Store individual ledger entries instead of updating account balances directly.

**Rationale**:
- **Immutability**: Ledger entries are append-only; once created, never modified
- **Auditability**: Complete transaction history for compliance and debugging
- **Accuracy**: Balance is derived from entries, preventing drift
- **Reconciliation**: Easy to verify system integrity at any point in time

**Trade-off**: Slightly more storage and balance calculation overhead, but worth it for financial accuracy.

### 4.2 Transactional Outbox Pattern

**Decision**: Events are written to a database table within the same transaction, then published asynchronously.

**Rationale**:
- **Reliability**: Events are guaranteed to be published (at-least-once delivery)
- **Atomicity**: Event creation is atomic with transaction completion
- **Decoupling**: Transaction processing doesn't wait for message broker

**Trade-off**: Slight delay in event publishing (typically < 100ms), but ensures zero event loss.

### 4.3 Idempotency Keys

**Decision**: Require unique idempotency key for each transfer request.

**Rationale**:
- **Safety**: Prevents duplicate transfers from network retries or client errors
- **Client-side generation**: Clients generate UUID ensuring uniqueness

**Trade-off**: Clients must implement key generation, but critical for financial operations.

### 4.4 Row-Level Locking (SELECT FOR UPDATE)

**Decision**: Lock account rows during balance check and transfer.

**Rationale**:
- **Prevents race conditions**: Two concurrent transfers from same account can't both succeed if insufficient funds
- **Consistency**: Ensures balance check and ledger entry creation are atomic

**Trade-off**: Reduces concurrency for same account, but necessary for correctness. Transactions involving different accounts can still run in parallel.

### 4.5 PostgreSQL vs NoSQL

**Decision**: Use PostgreSQL (RDBMS) over NoSQL databases.

**Rationale**:
- **ACID guarantees**: Native support for transactions, foreign keys, and constraints
- **Proven reliability**: Battle-tested for financial applications
- **Complex queries**: Support for aggregations, joins, and analytical queries
- **Consistency model**: Strong consistency by default

**Trade-off**: Slightly lower raw write throughput than some NoSQL, but PostgreSQL can handle 1000 TPS with proper tuning.

---

## 5. Scaling to 1,000 TPS

### 5.1 Database Optimizations

1. **Connection Pooling**: Use PgBouncer with 100-200 connections
2. **Indexes**: Strategic indexes on foreign keys and query patterns (already defined in schema)
3. **Partitioning**: Partition `ledger_entries` and `transactions` by month for long-term growth
4. **Read Replicas**: Route read-only queries (balance checks, history) to replicas
5. **Hardware**: Use SSD storage, 32GB+ RAM, and modern CPUs

### 5.2 Application Optimizations

1. **Horizontal Scaling**: Deploy multiple stateless API service instances
2. **Caching**: Cache account metadata (not balances) in Redis
3. **Batch Processing**: Group balance calculations if needed
4. **Async Event Publishing**: Separate workers for outbox processing

### 5.3 Capacity Planning

**Per Transaction Costs**:
- 1 transaction record insert
- 2 ledger entry inserts
- 1 event outbox insert
- 2 SELECT FOR UPDATE queries

**Total**: ~6 database operations per transfer

**Database Capacity**:
- PostgreSQL can handle 10,000+ simple writes/second on good hardware
- With 6 operations per transfer: ~1,600 TPS theoretical max
- Target 1,000 TPS leaves 60% headroom for spikes

### 5.4 Monitoring & Alerts

- **Latency**: p50, p95, p99 transfer latency
- **Throughput**: Transfers per second
- **Error Rate**: Failed transfers / total attempts
- **Balance Integrity**: Periodic reconciliation jobs
- **Event Lag**: Time between transaction and event publishing

---

## 6. Security Considerations

1. **Authentication**: API requires valid JWT tokens
2. **Authorization**: Users can only transfer from their own accounts
3. **Rate Limiting**: Per-user and per-IP limits to prevent abuse
4. **Fraud Detection**: Events feed into fraud detection service for real-time monitoring
5. **Encryption**: TLS for data in transit, encrypted storage for sensitive data
6. **Audit Logs**: All operations logged with user context

---

## 7. Future Enhancements

1. **Multi-Currency Support**: Already designed with `currency_code` in schema
2. **Scheduled Transfers**: Add `scheduled_at` field to transactions
3. **Transaction Reversal**: Create offsetting ledger entries
4. **External Transfers**: Add integration with payment providers
5. **Real-Time Balance Streaming**: Use CDC (Change Data Capture) from PostgreSQL

---

## 8. Testing Strategy

### 8.1 Unit Tests
- Transfer validation logic
- Balance calculation accuracy
- Idempotency handling

### 8.2 Integration Tests
- End-to-end transfer flow
- Concurrent transfer scenarios
- Event publishing reliability

### 8.3 Load Tests
- Sustained 1,000 TPS for 1 hour
- Burst to 2,000 TPS
- Database failover scenarios

### 8.4 Chaos Engineering
- Random service instance failures
- Network partitions
- Database connection loss

---

## Conclusion

This design provides a robust, ACID-compliant ledger service using double-entry bookkeeping principles. The architecture ensures:

✅ **Correctness**: Money can never be created or destroyed
✅ **Scalability**: Handles 1,000+ TPS with room to grow
✅ **Reliability**: At-least-once event delivery via transactional outbox
✅ **Auditability**: Complete immutable transaction history
✅ **Maintainability**: Clean separation of concerns, well-documented schema

The system is production-ready with proven patterns from the fintech industry.
