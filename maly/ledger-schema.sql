-- AstroPay Ledger Service - Database Schema
-- Double-Entry Bookkeeping System with ACID Guarantees

-- ============================================================================
-- 1. ACCOUNTS TABLE
-- ============================================================================
CREATE TABLE accounts (
    account_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    account_type VARCHAR(50) NOT NULL, -- 'USER_WALLET', 'SYSTEM_RESERVE', 'FEE_COLLECTION'
    currency_code CHAR(3) NOT NULL, -- ISO 4217: 'USD', 'EUR', 'BRL'
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    version INT NOT NULL DEFAULT 1, -- For optimistic locking if needed

    -- Constraints
    CONSTRAINT accounts_user_currency_unique UNIQUE(user_id, currency_code),
    CONSTRAINT accounts_status_check CHECK (status IN ('ACTIVE', 'FROZEN', 'CLOSED'))
);

-- Indexes for performance
CREATE INDEX idx_accounts_user_id ON accounts(user_id);
CREATE INDEX idx_accounts_status ON accounts(status) WHERE status = 'ACTIVE';

-- Trigger to update updated_at
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER update_accounts_updated_at
    BEFORE UPDATE ON accounts
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- ============================================================================
-- 2. TRANSACTIONS TABLE
-- ============================================================================
CREATE TABLE transactions (
    transaction_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key VARCHAR(255) UNIQUE NOT NULL,
    transaction_type VARCHAR(50) NOT NULL,
    amount DECIMAL(19, 4) NOT NULL,
    currency_code CHAR(3) NOT NULL,
    status VARCHAR(20) NOT NULL,
    source_account_id UUID NOT NULL,
    destination_account_id UUID NOT NULL,
    description TEXT,
    metadata JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,

    -- Constraints
    CONSTRAINT txn_amount_positive CHECK (amount > 0),
    CONSTRAINT txn_different_accounts CHECK (source_account_id != destination_account_id),
    CONSTRAINT txn_status_check CHECK (status IN ('PENDING', 'COMPLETED', 'FAILED', 'REVERSED')),
    CONSTRAINT txn_type_check CHECK (transaction_type IN ('INTERNAL_TRANSFER', 'DEPOSIT', 'WITHDRAWAL', 'FEE', 'REFUND')),

    -- Foreign Keys
    FOREIGN KEY (source_account_id) REFERENCES accounts(account_id),
    FOREIGN KEY (destination_account_id) REFERENCES accounts(account_id)
);

-- Indexes for performance
CREATE INDEX idx_transactions_source ON transactions(source_account_id, created_at DESC);
CREATE INDEX idx_transactions_destination ON transactions(destination_account_id, created_at DESC);
CREATE INDEX idx_transactions_idempotency ON transactions(idempotency_key);
CREATE INDEX idx_transactions_created_at ON transactions(created_at DESC);
CREATE INDEX idx_transactions_status ON transactions(status) WHERE status = 'PENDING';

-- ============================================================================
-- 3. LEDGER ENTRIES TABLE (Core of Double-Entry System)
-- ============================================================================
CREATE TABLE ledger_entries (
    entry_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_id UUID NOT NULL,
    account_id UUID NOT NULL,
    entry_type VARCHAR(10) NOT NULL,
    amount DECIMAL(19, 4) NOT NULL,
    currency_code CHAR(3) NOT NULL,
    balance_after DECIMAL(19, 4) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- Constraints
    CONSTRAINT ledger_amount_positive CHECK (amount > 0),
    CONSTRAINT ledger_entry_type_check CHECK (entry_type IN ('DEBIT', 'CREDIT')),

    -- Foreign Keys
    FOREIGN KEY (transaction_id) REFERENCES transactions(transaction_id),
    FOREIGN KEY (account_id) REFERENCES accounts(account_id)
);

-- Indexes for performance
CREATE INDEX idx_ledger_transaction ON ledger_entries(transaction_id);
CREATE INDEX idx_ledger_account ON ledger_entries(account_id, created_at DESC);
CREATE INDEX idx_ledger_created_at ON ledger_entries(created_at DESC);

-- Partial index for recent entries (hot data)
CREATE INDEX idx_ledger_recent ON ledger_entries(account_id, created_at DESC)
    WHERE created_at > NOW() - INTERVAL '30 days';

-- ============================================================================
-- 4. EVENT OUTBOX TABLE (Transactional Outbox Pattern)
-- ============================================================================
CREATE TABLE event_outbox (
    event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type VARCHAR(50) NOT NULL,
    aggregate_id UUID NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    retry_count INT NOT NULL DEFAULT 0,
    last_error TEXT,

    -- Constraints
    CONSTRAINT outbox_status_check CHECK (status IN ('PENDING', 'PROCESSED', 'FAILED'))
);

-- Indexes for performance
CREATE INDEX idx_outbox_status ON event_outbox(status, created_at) WHERE status = 'PENDING';
CREATE INDEX idx_outbox_aggregate ON event_outbox(aggregate_type, aggregate_id);
CREATE INDEX idx_outbox_created_at ON event_outbox(created_at DESC);

-- ============================================================================
-- 5. HELPER FUNCTIONS
-- ============================================================================

-- Function to calculate current balance for an account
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

-- Function to get balance at a specific point in time
CREATE OR REPLACE FUNCTION get_account_balance_at(p_account_id UUID, p_timestamp TIMESTAMPTZ)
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
    WHERE account_id = p_account_id
      AND created_at <= p_timestamp;

    RETURN balance;
END;
$$ LANGUAGE plpgsql STABLE;

-- ============================================================================
-- 6. VIEWS FOR MONITORING AND RECONCILIATION
-- ============================================================================

-- View to check double-entry balance per transaction
CREATE OR REPLACE VIEW v_transaction_balance_check AS
SELECT
    t.transaction_id,
    t.status,
    t.amount as transaction_amount,
    SUM(CASE WHEN le.entry_type = 'DEBIT' THEN le.amount ELSE 0 END) as total_debits,
    SUM(CASE WHEN le.entry_type = 'CREDIT' THEN le.amount ELSE 0 END) as total_credits,
    SUM(CASE WHEN le.entry_type = 'DEBIT' THEN le.amount ELSE -le.amount END) as balance_diff,
    CASE
        WHEN SUM(CASE WHEN le.entry_type = 'DEBIT' THEN le.amount ELSE -le.amount END) = 0
        THEN 'BALANCED'
        ELSE 'UNBALANCED'
    END as balance_status
FROM transactions t
LEFT JOIN ledger_entries le ON t.transaction_id = le.transaction_id
GROUP BY t.transaction_id, t.status, t.amount;

-- View for account balances (current)
CREATE OR REPLACE VIEW v_account_balances AS
SELECT
    a.account_id,
    a.user_id,
    a.account_type,
    a.currency_code,
    a.status,
    COALESCE(
        SUM(CASE WHEN le.entry_type = 'CREDIT' THEN le.amount ELSE -le.amount END),
        0
    ) as current_balance,
    COUNT(le.entry_id) as total_entries,
    MAX(le.created_at) as last_activity
FROM accounts a
LEFT JOIN ledger_entries le ON a.account_id = le.account_id
GROUP BY a.account_id, a.user_id, a.account_type, a.currency_code, a.status;

-- View for transaction history with balance info
CREATE OR REPLACE VIEW v_transaction_history AS
SELECT
    t.transaction_id,
    t.idempotency_key,
    t.transaction_type,
    t.amount,
    t.currency_code,
    t.status,
    t.source_account_id,
    sa.user_id as source_user_id,
    t.destination_account_id,
    da.user_id as destination_user_id,
    t.description,
    t.metadata,
    t.created_at,
    t.completed_at,
    EXTRACT(EPOCH FROM (COALESCE(t.completed_at, NOW()) - t.created_at)) as duration_seconds
FROM transactions t
JOIN accounts sa ON t.source_account_id = sa.account_id
JOIN accounts da ON t.destination_account_id = da.account_id;

-- ============================================================================
-- 7. RECONCILIATION & INTEGRITY CHECKS
-- ============================================================================

-- Function to verify system-wide balance integrity
-- Total money in system should remain constant (except for external deposits/withdrawals)
CREATE OR REPLACE FUNCTION verify_system_integrity()
RETURNS TABLE(
    total_system_balance DECIMAL(19, 4),
    total_credits DECIMAL(19, 4),
    total_debits DECIMAL(19, 4),
    entry_count BIGINT,
    is_balanced BOOLEAN
) AS $$
BEGIN
    RETURN QUERY
    SELECT
        COALESCE(SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE -amount END), 0) as total_system_balance,
        COALESCE(SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END), 0) as total_credits,
        COALESCE(SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE 0 END), 0) as total_debits,
        COUNT(*) as entry_count,
        (COALESCE(SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END), 0) =
         COALESCE(SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE 0 END), 0)) as is_balanced
    FROM ledger_entries;
END;
$$ LANGUAGE plpgsql STABLE;

-- ============================================================================
-- 8. PARTITIONING (Optional - for long-term scalability)
-- ============================================================================

-- Example: Partition ledger_entries by month
-- Uncomment if needed for very high volumes

-- ALTER TABLE ledger_entries RENAME TO ledger_entries_template;
--
-- CREATE TABLE ledger_entries (
--     LIKE ledger_entries_template INCLUDING ALL
-- ) PARTITION BY RANGE (created_at);
--
-- -- Create partitions for each month
-- CREATE TABLE ledger_entries_2025_01 PARTITION OF ledger_entries
--     FOR VALUES FROM ('2025-01-01') TO ('2025-02-01');
--
-- CREATE TABLE ledger_entries_2025_02 PARTITION OF ledger_entries
--     FOR VALUES FROM ('2025-02-01') TO ('2025-03-01');
-- ... and so on

-- ============================================================================
-- 9. SAMPLE DATA (for testing)
-- ============================================================================

-- Create system accounts
INSERT INTO accounts (account_id, user_id, account_type, currency_code, status)
VALUES
    ('00000000-0000-0000-0000-000000000001'::UUID, '00000000-0000-0000-0000-000000000001'::UUID, 'SYSTEM_RESERVE', 'USD', 'ACTIVE'),
    ('00000000-0000-0000-0000-000000000002'::UUID, '00000000-0000-0000-0000-000000000002'::UUID, 'FEE_COLLECTION', 'USD', 'ACTIVE');

-- Create sample user accounts
INSERT INTO accounts (user_id, account_type, currency_code, status)
VALUES
    ('11111111-1111-1111-1111-111111111111'::UUID, 'USER_WALLET', 'USD', 'ACTIVE'),
    ('22222222-2222-2222-2222-222222222222'::UUID, 'USER_WALLET', 'USD', 'ACTIVE');

-- ============================================================================
-- 10. PERFORMANCE TUNING CONFIGURATIONS
-- ============================================================================

-- Recommended PostgreSQL settings for high-throughput ledger:
-- (Add to postgresql.conf)

-- shared_buffers = 4GB                    # 25% of RAM
-- effective_cache_size = 12GB             # 75% of RAM
-- maintenance_work_mem = 1GB
-- checkpoint_completion_target = 0.9
-- wal_buffers = 16MB
-- default_statistics_target = 100
-- random_page_cost = 1.1                  # For SSD storage
-- effective_io_concurrency = 200          # For SSD storage
-- work_mem = 10MB
-- max_worker_processes = 8
-- max_parallel_workers_per_gather = 4
-- max_parallel_workers = 8
-- max_connections = 200

-- ============================================================================
-- END OF SCHEMA
-- ============================================================================

-- Verification queries to run after setup:
-- SELECT * FROM verify_system_integrity();
-- SELECT * FROM v_transaction_balance_check WHERE balance_status = 'UNBALANCED';
-- SELECT * FROM v_account_balances;
