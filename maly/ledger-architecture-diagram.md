# AstroPay Ledger Service - Architecture Diagrams

## 1. High-Level System Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          Client Applications                             │
│                  (Web, Mobile, Internal Services)                        │
└──────────────────────────────┬──────────────────────────────────────────┘
                               │
                               │ HTTPS (TLS 1.3)
                               │
┌──────────────────────────────▼──────────────────────────────────────────┐
│                       API Gateway / Load Balancer                        │
│                    (Rate Limiting, Authentication)                       │
└──────────────────────────────┬──────────────────────────────────────────┘
                               │
                ┌──────────────┴──────────────┐
                │                             │
        ┌───────▼────────┐           ┌───────▼────────┐
        │  Ledger API    │           │  Ledger API    │
        │  Instance #1   │    ...    │  Instance #N   │
        │                │           │                │
        │ - Transfer API │           │ - Transfer API │
        │ - Balance API  │           │ - Balance API  │
        │ - History API  │           │ - History API  │
        └───────┬────────┘           └───────┬────────┘
                │                             │
                └──────────────┬──────────────┘
                               │
                               │ Connection Pool (PgBouncer)
                               │
        ┌──────────────────────▼──────────────────────┐
        │         PostgreSQL Primary (Write)          │
        │                                             │
        │  Tables:                                    │
        │  ├─ accounts                                │
        │  ├─ transactions                            │
        │  ├─ ledger_entries (double-entry core)     │
        │  └─ event_outbox                           │
        │                                             │
        │  ACID Guarantees:                          │
        │  ✓ Serializable Isolation                  │
        │  ✓ Foreign Key Constraints                 │
        │  ✓ CHECK Constraints                       │
        │  ✓ WAL (Write-Ahead Logging)              │
        └──────────────────┬──┬───────────────────────┘
                           │  │
                Streaming  │  │  Streaming
                Replication│  │  Replication
                           │  │
        ┌──────────────────▼──▼───────────────────────┐
        │   PostgreSQL Read Replicas (Read-only)      │
        │   - Balance queries                          │
        │   - Transaction history                      │
        │   - Analytics queries                        │
        └──────────────────────────────────────────────┘

        ┌──────────────────────────────────────────────┐
        │        Event Publisher (Outbox Worker)       │
        │                                              │
        │  Polls: event_outbox table (100ms interval)  │
        │  Publishes: Kafka/RabbitMQ                  │
        └──────────────────┬───────────────────────────┘
                           │
                           │
        ┌──────────────────▼───────────────────────────┐
        │         Message Broker (Kafka/RabbitMQ)      │
        │                                              │
        │  Topics:                                     │
        │  - TRANSACTION.TRANSFER_COMPLETED            │
        │  - TRANSACTION.TRANSFER_FAILED               │
        │  - TRANSACTION.TRANSFER_REVERSED             │
        └──────────────────┬───────────────────────────┘
                           │
        ┌──────────────────┼───────────────────────────┐
        │                  │                           │
┌───────▼─────────┐ ┌─────▼──────────┐ ┌─────────▼────────┐
│ Notifications   │ │ Fraud Detection│ │    Rewards       │
│    Service      │ │    Service     │ │    Service       │
│                 │ │                │ │                  │
│ - Email alerts  │ │ - ML models    │ │ - Points calc   │
│ - Push notif.   │ │ - Rule engine  │ │ - Cashback      │
│ - SMS           │ │ - Block acct   │ │ - Promotions    │
└─────────────────┘ └────────────────┘ └──────────────────┘
```

---

## 2. Transfer Flow Sequence Diagram

```
Client          API Service      PostgreSQL         Event Worker      Message Broker    Downstream
  │                 │                 │                   │                  │              │
  │  POST /transfer │                 │                   │                  │              │
  ├────────────────>│                 │                   │                  │              │
  │                 │                 │                   │                  │              │
  │                 │ BEGIN TRANSACTION                   │                  │              │
  │                 ├────────────────>│                   │                  │              │
  │                 │                 │                   │                  │              │
  │                 │ SELECT idempotency                  │                  │              │
  │                 ├────────────────>│                   │                  │              │
  │                 │<────────────────┤                   │                  │              │
  │                 │  (not found)    │                   │                  │              │
  │                 │                 │                   │                  │              │
  │                 │ SELECT accounts FOR UPDATE          │                  │              │
  │                 ├────────────────>│                   │                  │              │
  │                 │<────────────────┤                   │                  │              │
  │                 │  (locked rows)  │                   │                  │              │
  │                 │                 │                   │                  │              │
  │                 │ Check balance   │                   │                  │              │
  │                 ├────────────────>│                   │                  │              │
  │                 │<────────────────┤                   │                  │              │
  │                 │  (sufficient)   │                   │                  │              │
  │                 │                 │                   │                  │              │
  │                 │ INSERT transaction (PENDING)        │                  │              │
  │                 ├────────────────>│                   │                  │              │
  │                 │                 │                   │                  │              │
  │                 │ INSERT ledger_entry (DEBIT)         │                  │              │
  │                 ├────────────────>│                   │                  │              │
  │                 │                 │                   │                  │              │
  │                 │ INSERT ledger_entry (CREDIT)        │                  │              │
  │                 ├────────────────>│                   │                  │              │
  │                 │                 │                   │                  │              │
  │                 │ UPDATE transaction (COMPLETED)      │                  │              │
  │                 ├────────────────>│                   │                  │              │
  │                 │                 │                   │                  │              │
  │                 │ INSERT event_outbox                 │                  │              │
  │                 ├────────────────>│                   │                  │              │
  │                 │                 │                   │                  │              │
  │                 │ COMMIT          │                   │                  │              │
  │                 ├────────────────>│                   │                  │              │
  │                 │<────────────────┤                   │                  │              │
  │                 │   (success)     │                   │                  │              │
  │                 │                 │                   │                  │              │
  │  200 OK         │                 │                   │                  │              │
  │<────────────────┤                 │                   │                  │              │
  │  transaction_id │                 │                   │                  │              │
  │                 │                 │                   │                  │              │
  │                 │                 │  (async polling)  │                  │              │
  │                 │                 │                   │                  │              │
  │                 │                 │ SELECT outbox (FOR UPDATE SKIP LOCKED)              │
  │                 │                 │<──────────────────┤                  │              │
  │                 │                 ├──────────────────>│                  │              │
  │                 │                 │  (pending events) │                  │              │
  │                 │                 │                   │                  │              │
  │                 │                 │                   │  Publish event   │              │
  │                 │                 │                   ├─────────────────>│              │
  │                 │                 │                   │                  │              │
  │                 │                 │                   │                  │  Consume     │
  │                 │                 │                   │                  ├─────────────>│
  │                 │                 │                   │                  │              │
  │                 │                 │ UPDATE outbox (PROCESSED)            │              │
  │                 │                 │<──────────────────┤                  │              │
  │                 │                 ├──────────────────>│                  │              │
```

---

## 3. Database Entity Relationship Diagram

```
┌─────────────────────────────┐
│        ACCOUNTS             │
│─────────────────────────────│
│ PK account_id (UUID)        │
│    user_id (UUID)           │
│    account_type (VARCHAR)   │
│    currency_code (CHAR(3))  │
│    status (VARCHAR)         │
│    created_at (TIMESTAMPTZ) │
│    updated_at (TIMESTAMPTZ) │
│    version (INT)            │
└──────────┬──────────────────┘
           │
           │ 1
           │
           │ *
┌──────────▼──────────────────┐         ┌─────────────────────────────┐
│   LEDGER_ENTRIES            │         │      TRANSACTIONS           │
│─────────────────────────────│         │─────────────────────────────│
│ PK entry_id (UUID)          │    *    │ PK transaction_id (UUID)    │
│ FK transaction_id (UUID)    │◄────────┤    idempotency_key (VARCHAR)│
│ FK account_id (UUID)        │      1  │    transaction_type         │
│    entry_type (VARCHAR)     │         │    amount (DECIMAL)         │
│    amount (DECIMAL)         │         │    currency_code (CHAR(3))  │
│    currency_code (CHAR(3))  │         │    status (VARCHAR)         │
│    balance_after (DECIMAL)  │         │ FK source_account_id (UUID) │
│    created_at (TIMESTAMPTZ) │         │ FK destination_account_id   │
└─────────────────────────────┘         │    description (TEXT)       │
                                        │    metadata (JSONB)         │
                                        │    created_at (TIMESTAMPTZ) │
                                        │    completed_at             │
                                        └──────────┬──────────────────┘
                                                   │
                                                   │ 1
                                                   │
                                                   │ *
                                        ┌──────────▼──────────────────┐
                                        │     EVENT_OUTBOX            │
                                        │─────────────────────────────│
                                        │ PK event_id (UUID)          │
                                        │    aggregate_type (VARCHAR) │
                                        │    aggregate_id (UUID)      │
                                        │    event_type (VARCHAR)     │
                                        │    payload (JSONB)          │
                                        │    created_at (TIMESTAMPTZ) │
                                        │    processed_at             │
                                        │    status (VARCHAR)         │
                                        │    retry_count (INT)        │
                                        └─────────────────────────────┘

Key Relationships:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
• One TRANSACTION creates exactly TWO LEDGER_ENTRIES (debit + credit)
• Each LEDGER_ENTRY belongs to one ACCOUNT
• Each TRANSACTION has a source and destination ACCOUNT
• Each completed TRANSACTION produces one EVENT_OUTBOX entry
```

---

## 4. Double-Entry Ledger Flow

```
Transfer: User A sends $100 to User B

┌─────────────────────────────────────────────────────────────────┐
│                    TRANSACTION RECORD                            │
│─────────────────────────────────────────────────────────────────│
│ transaction_id: txn_001                                         │
│ amount: 100.00 USD                                              │
│ source: Account A (User A)                                      │
│ destination: Account B (User B)                                 │
│ status: COMPLETED                                               │
└─────────────────────────────────────────────────────────────────┘
                              │
                              │ Creates
                              ▼
        ┌─────────────────────────────────────────────┐
        │         TWO LEDGER ENTRIES                  │
        └─────────────────────────────────────────────┘
                      │               │
         ┌────────────┘               └────────────┐
         │                                         │
         ▼                                         ▼
┌──────────────────────┐              ┌──────────────────────┐
│   DEBIT ENTRY        │              │   CREDIT ENTRY       │
│──────────────────────│              │──────────────────────│
│ account: Account A   │              │ account: Account B   │
│ type: DEBIT          │              │ type: CREDIT         │
│ amount: 100.00       │              │ amount: 100.00       │
│ balance_after: 400   │              │ balance_after: 1100  │
│ (was 500)            │              │ (was 1000)           │
└──────────────────────┘              └──────────────────────┘

Mathematical Invariant: SUM(DEBITS) = SUM(CREDITS) per transaction

Verification:
✓ Total DEBITS = 100.00
✓ Total CREDITS = 100.00
✓ Balance = 0 (system remains balanced)

Account Balances:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Account A: SUM(CREDITS) - SUM(DEBITS) = New Balance
           (500 previous) - (100 debit) = 400

Account B: SUM(CREDITS) - SUM(DEBITS) = New Balance
           (1000 previous) + (100 credit) = 1100

Total System: SUM(all CREDITS) = SUM(all DEBITS) ✓
```

---

## 5. Concurrency Control - Race Condition Prevention

```
Scenario: Two concurrent transfers from the same account

TIME     │ Transfer #1                    │ Transfer #2
─────────┼────────────────────────────────┼─────────────────────────────
t0       │ BEGIN TRANSACTION              │
         │                                │
t1       │ SELECT ... FOR UPDATE          │
         │ (locks Account A row)          │
         │                                │
t2       │ Check balance: $500            │ BEGIN TRANSACTION
         │ Amount: $400 ✓                 │
         │                                │
t3       │                                │ SELECT ... FOR UPDATE
         │                                │ ⏸️ BLOCKED (waiting for lock)
         │                                │
t4       │ INSERT ledger entries          │
         │ New balance: $100              │ (still waiting...)
         │                                │
t5       │ COMMIT                         │
         │ (releases lock)                │ (still waiting...)
         │                                │
t6       │                                │ ✓ Lock acquired
         │                                │ Check balance: $100
         │                                │ Amount: $200 ✓
         │                                │
t7       │                                │ INSERT ledger entries
         │                                │ New balance: -$100 ❌
         │                                │
t8       │                                │ COMMIT
         │                                │ (releases lock)

Result WITHOUT locking:
❌ Both transfers succeed, Account A has -$100 (overdraft)

Result WITH locking:
✓ Transfer #1 succeeds (balance: $500 → $100)
✓ Transfer #2 waits for #1 to complete
✓ Transfer #2 sees updated balance ($100)
✓ Transfer #2 succeeds (balance: $100 → -$100 rejected OR succeeds)

The SELECT FOR UPDATE ensures serialized access per account.
```

---

## 6. Event Flow - Transactional Outbox Pattern

```
┌────────────────────────────────────────────────────────────────┐
│                    Why Outbox Pattern?                         │
│────────────────────────────────────────────────────────────────│
│                                                                │
│  Problem: Direct message publishing is unreliable              │
│                                                                │
│  ┌──────────────┐                                             │
│  │ 1. Transfer  │  ──┐                                        │
│  │    succeeds  │    │                                        │
│  └──────────────┘    │                                        │
│                      ├─> ❌ Network error to Kafka            │
│  ┌──────────────┐    │   ❌ Event lost!                       │
│  │ 2. Publish   │  ──┘   ❌ Downstream services unaware       │
│  │    event     │                                             │
│  └──────────────┘                                             │
│                                                                │
│────────────────────────────────────────────────────────────────│
│                                                                │
│  Solution: Write event to database in same transaction        │
│                                                                │
│  ┌──────────────────────────────────────────────────────────┐ │
│  │         DATABASE TRANSACTION (ACID)                      │ │
│  │──────────────────────────────────────────────────────────│ │
│  │  1. UPDATE accounts                                      │ │
│  │  2. INSERT ledger_entries                                │ │
│  │  3. UPDATE transactions                                  │ │
│  │  4. INSERT event_outbox  ←─ Guaranteed!                  │ │
│  │                                                          │ │
│  │  COMMIT ✓                                                │ │
│  └──────────────────────────────────────────────────────────┘ │
│                      │                                         │
│                      │ (separate process)                      │
│                      ▼                                         │
│  ┌──────────────────────────────────────────────────────────┐ │
│  │        EVENT PUBLISHER (polls outbox)                    │ │
│  │──────────────────────────────────────────────────────────│ │
│  │  - Polls every 100ms                                     │ │
│  │  - SELECT FOR UPDATE SKIP LOCKED (parallel workers)      │ │
│  │  - Retries on failure (exponential backoff)              │ │
│  │  - Marks processed after Kafka ACK                       │ │
│  └──────────────────────────────────────────────────────────┘ │
│                      │                                         │
│                      ▼                                         │
│                   Kafka                                        │
│                                                                │
│  Guarantees:                                                   │
│  ✓ At-least-once delivery (may duplicate, but won't lose)     │
│  ✓ Event order preserved (per transaction)                    │
│  ✓ Survives network failures, Kafka downtime, restarts        │
└────────────────────────────────────────────────────────────────┘
```

---

## 7. Scaling Architecture (Beyond 1,000 TPS)

```
For growth to 10,000+ TPS:

┌─────────────────────────────────────────────────────────────────┐
│                    SCALING STRATEGIES                            │
└─────────────────────────────────────────────────────────────────┘

1. DATABASE SCALING
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   ┌────────────────┐
   │  Partitioning  │  Split ledger_entries by date/account
   │  (Sharding)    │  Distribute across multiple databases
   └────────────────┘

   ┌────────────────┐
   │ Read Replicas  │  Route read queries (balances, history)
   │ (10+ nodes)    │  to dedicated replicas
   └────────────────┘

   ┌────────────────┐
   │ CQRS Pattern   │  Separate write model (PostgreSQL)
   │                │  from read model (Elasticsearch/Redis)
   └────────────────┘


2. APPLICATION SCALING
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   ┌────────────────┐
   │ Horizontal     │  Deploy 50-100 API service instances
   │ Auto-scaling   │  Kubernetes with HPA (CPU/latency based)
   └────────────────┘

   ┌────────────────┐
   │ Connection     │  PgBouncer pool (transaction mode)
   │ Pooling        │  Max 500 connections per database
   └────────────────┘

   ┌────────────────┐
   │ Caching Layer  │  Redis for account metadata (not balances!)
   │ (Redis)        │  10-minute TTL for user profiles
   └────────────────┘


3. EVENT SYSTEM SCALING
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   ┌────────────────┐
   │ Kafka Cluster  │  10 partitions per topic
   │ (Multi-broker) │  Replication factor: 3
   └────────────────┘

   ┌────────────────┐
   │ Multiple       │  10-20 outbox worker instances
   │ Publishers     │  Each polls 100 events/batch
   └────────────────┘

   ┌────────────────┐
   │ CDC (Debezium) │  Alternative: Stream changes directly
   │                │  from PostgreSQL WAL to Kafka
   └────────────────┘


4. OBSERVABILITY
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
   ┌────────────────┐
   │ Metrics        │  Prometheus + Grafana
   │ (Real-time)    │  - Latency (p50, p95, p99)
   │                │  - Throughput (TPS)
   │                │  - Error rates
   │                │  - DB connection pool stats
   └────────────────┘

   ┌────────────────┐
   │ Distributed    │  Jaeger/Tempo for request tracing
   │ Tracing        │  Track end-to-end transfer flow
   └────────────────┘

   ┌────────────────┐
   │ Alerting       │  PagerDuty integration
   │                │  - p99 latency > 1s
   │                │  - Error rate > 0.1%
   │                │  - Balance integrity check fails
   └────────────────┘
```

---

## 8. Disaster Recovery & High Availability

```
┌─────────────────────────────────────────────────────────────────┐
│                    HA ARCHITECTURE                               │
└─────────────────────────────────────────────────────────────────┘

Geographic Distribution (Multi-Region):

Region: US-EAST                      Region: US-WEST
┌──────────────────────┐             ┌──────────────────────┐
│  API Services (10)   │             │  API Services (10)   │
│  PostgreSQL Primary  │──Streaming─>│  PostgreSQL Standby  │
│  Kafka Cluster (3)   │ Replication │  Kafka Cluster (3)   │
└──────────────────────┘             └──────────────────────┘
         │                                     │
         └─────────────┬───────────────────────┘
                       │
              Global Load Balancer
                (Route 53 / Cloudflare)


Failover Strategy:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
1. Primary database failure
   └─> Automatic promotion of standby to primary (< 30s)
   └─> DNS update to route traffic to new primary
   └─> Zero data loss (synchronous replication)

2. Entire region failure
   └─> Route all traffic to secondary region
   └─> Promote standby database
   └─> RTO: 5 minutes, RPO: 0 (no data loss)

3. Split-brain prevention
   └─> Use distributed consensus (etcd/Consul)
   └─> Fencing mechanism to prevent dual-primary


Backup Strategy:
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
- Continuous WAL archiving to S3
- Daily full backups (retained 90 days)
- Point-in-time recovery (PITR) to any second
- Regular restore drills (monthly)
- Immutable backups (prevent ransomware)
```

---

## 9. Security Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    SECURITY LAYERS                               │
└─────────────────────────────────────────────────────────────────┘

Layer 1: Network Security
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
┌─────────────────┐
│  VPC / Private  │  API services in private subnet
│  Subnets        │  Only load balancer in public subnet
└─────────────────┘

┌─────────────────┐
│  Security       │  Restrict database access to API subnet only
│  Groups         │  No public internet access to database
└─────────────────┘


Layer 2: Application Security
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
┌─────────────────┐
│  JWT Auth       │  Every request requires valid token
│                 │  Claims: user_id, account_id, scopes
└─────────────────┘

┌─────────────────┐
│  Authorization  │  Users can only transfer from own accounts
│  Checks         │  Service accounts have elevated permissions
└─────────────────┘

┌─────────────────┐
│  Rate Limiting  │  Per-user: 100 req/min
│                 │  Per-IP: 1000 req/min
│                 │  Global: 10,000 req/sec
└─────────────────┘

┌─────────────────┐
│  Input          │  Validate all inputs (amount, currency, IDs)
│  Validation     │  Prevent SQL injection, XSS
└─────────────────┘


Layer 3: Data Security
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
┌─────────────────┐
│  Encryption     │  TLS 1.3 for all communications
│  (in transit)   │  mTLS between internal services
└─────────────────┘

┌─────────────────┐
│  Encryption     │  PostgreSQL transparent encryption (TDE)
│  (at rest)      │  S3 backups encrypted with KMS
└─────────────────┘

┌─────────────────┐
│  PII Masking    │  Sensitive fields logged as [REDACTED]
│                 │  Separate PII database if needed
└─────────────────┘


Layer 4: Monitoring & Response
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
┌─────────────────┐
│  Audit Logs     │  Every transaction logged with:
│                 │  - User ID, IP address, timestamp
│                 │  - Source/dest accounts, amount
│                 │  - Success/failure reason
└─────────────────┘

┌─────────────────┐
│  Fraud          │  Real-time detection:
│  Detection      │  - Unusual transfer patterns
│                 │  - Velocity checks (max $X per day)
│                 │  - Geographic anomalies
└─────────────────┘

┌─────────────────┐
│  Incident       │  Automated response:
│  Response       │  - Auto-freeze suspicious accounts
│                 │  - Alert security team
│                 │  - Transaction reversal capability
└─────────────────┘
```

This architecture ensures the AstroPay Ledger Service is secure, scalable, and reliable for handling financial transactions at scale.
