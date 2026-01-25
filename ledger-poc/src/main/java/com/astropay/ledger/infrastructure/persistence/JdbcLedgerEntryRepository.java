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
            PreparedStatement ps = connection.prepareStatement(sql, new String[]{"entry_id"});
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
