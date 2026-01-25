package com.astropay.ledger.infrastructure.persistence;

import com.astropay.ledger.domain.model.Account;
import com.astropay.ledger.domain.model.AccountStatus;
import com.astropay.ledger.domain.repository.AccountRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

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
            .createdAt(rs.getTimestamp("created_at").toInstant())
            .build();
    
    @Override
    public Optional<Account> findByUserIdForUpdate(UUID userId) {
        String sql = """
            SELECT a.account_id, a.user_id, a.currency, a.status, a.created_at,
                   b.balance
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
                   b.balance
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
    public void updateBalance(Account account) {
        String sql = """
            UPDATE account_balances 
            SET balance = ?, updated_at = NOW()
            WHERE account_id = ?
            """;
        
        jdbcTemplate.update(sql, account.getBalance(), account.getAccountId());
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
            INSERT INTO account_balances (account_id, balance, updated_at)
            VALUES (?, ?, NOW())
            """;
        
        jdbcTemplate.update(balanceSql,
                account.getAccountId(),
                account.getBalance());
        
        return account;
    }
}
