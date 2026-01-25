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
