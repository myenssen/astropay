package com.astropay.ledger.application.service;

import com.astropay.ledger.application.dto.TransferRequest;
import com.astropay.ledger.application.dto.TransferResult;
import com.astropay.ledger.domain.model.*;
import com.astropay.ledger.domain.repository.AccountRepository;
import com.astropay.ledger.domain.repository.LedgerEntryRepository;
import com.astropay.ledger.domain.repository.TransactionRepository;
import com.astropay.ledger.domain.service.EventPublisher;
import com.astropay.ledger.domain.service.IdempotencyService;
import io.micrometer.tracing.Tracer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class TransferService {
    
    private final AccountRepository accountRepository;
    private final TransactionRepository transactionRepository;
    private final LedgerEntryRepository ledgerEntryRepository;
    private final IdempotencyService idempotencyService;
    private final EventPublisher eventPublisher;
    private final Tracer tracer;
    
    @Transactional
    public TransferResult transfer(TransferRequest request) {
        log.info("Processing transfer request: idempotencyKey={}, sourceUserId={}, destUserId={}, amount={}", 
                request.getIdempotencyKey(), request.getSourceUserId(), 
                request.getDestinationUserId(), request.getAmount());
        
        if (tracer.currentSpan() != null) {
            tracer.currentSpan().tag("idempotency.key", request.getIdempotencyKey());
            tracer.currentSpan().tag("transfer.amount", request.getAmount().toString());
        }
        
        Optional<UUID> cachedTxId = idempotencyService.getCachedTransactionId(request.getIdempotencyKey());
        if (cachedTxId.isPresent()) {
            log.info("Idempotency key found in cache, returning cached result: txId={}", cachedTxId.get());
            return TransferResult.fromCached(cachedTxId.get());
        }
        
        Optional<Transaction> existingTx = transactionRepository.findByIdempotencyKey(request.getIdempotencyKey());
        if (existingTx.isPresent()) {
            log.info("Idempotency key found in database, reconstructing cache: txId={}", existingTx.get().getTransactionId());
            idempotencyService.cacheTransactionId(request.getIdempotencyKey(), existingTx.get().getTransactionId());
            return TransferResult.fromExisting(existingTx.get());
        }
        
        Account source = lockAccount(request.getSourceUserId(), "source");
        Account destination = lockAccount(request.getDestinationUserId(), "destination");
        
        validateTransfer(source, destination, request);
        
        Transaction transaction = createTransaction(request, source, destination);
        
        Account updatedSource = executeDebit(source, transaction);
        Account updatedDest = executeCredit(destination, transaction);
        
        accountRepository.updateBalance(updatedSource);
        accountRepository.updateBalance(updatedDest);
        
        transactionRepository.updateStatus(transaction.getTransactionId(), TransactionStatus.COMPLETED);
        
        idempotencyService.cacheTransactionId(request.getIdempotencyKey(), transaction.getTransactionId());
        
        publishTransferEvent(transaction, request);
        
        log.info("Transfer completed successfully: txId={}", transaction.getTransactionId());
        
        return TransferResult.fromCompleted(transaction);
    }
    
    private Account lockAccount(UUID userId, String accountType) {
        return accountRepository.findByUserIdForUpdate(userId)
                .orElseThrow(() -> {
                    log.error("Account not found for user: userId={}, type={}", userId, accountType);
                    return new AccountNotFoundException(userId);
                });
    }
    
    private void validateTransfer(Account source, Account destination, TransferRequest request) {
        if (!source.isActive()) {
            throw new AccountNotActiveException(source.getAccountId());
        }
        
        if (!destination.isActive()) {
            throw new AccountNotActiveException(destination.getAccountId());
        }
        
        if (!source.hasSufficientBalance(request.getAmount())) {
            log.warn("Insufficient balance: accountId={}, balance={}, requested={}", 
                    source.getAccountId(), source.getBalance(), request.getAmount());
            throw new InsufficientBalanceException(source.getAccountId(), source.getBalance(), request.getAmount());
        }
        
        if (!source.getCurrency().equals(destination.getCurrency())) {
            throw new CurrencyMismatchException(source.getCurrency(), destination.getCurrency());
        }
    }
    
    private Transaction createTransaction(TransferRequest request, Account source, Account destination) {
        Transaction transaction = Transaction.builder()
                .transactionId(UUID.randomUUID())
                .idempotencyKey(request.getIdempotencyKey())
                .sourceAccountId(source.getAccountId())
                .destinationAccountId(destination.getAccountId())
                .amount(request.getAmount())
                .currency(source.getCurrency())
                .status(TransactionStatus.PENDING)
                .createdAt(Instant.now())
                .build();
        
        return transactionRepository.save(transaction);
    }
    
    private Account executeDebit(Account source, Transaction transaction) {
        Account updatedSource = source.debit(transaction.getAmount());
        
        LedgerEntry debitEntry = LedgerEntry.builder()
                .transactionId(transaction.getTransactionId())
                .accountId(source.getAccountId())
                .entryType(EntryType.DEBIT)
                .amount(transaction.getAmount())
                .balanceAfter(updatedSource.getBalance())
                .createdAt(Instant.now())
                .build();
        
        ledgerEntryRepository.save(debitEntry);
        
        log.debug("Created DEBIT entry: txId={}, accountId={}, amount={}, balanceAfter={}", 
                transaction.getTransactionId(), source.getAccountId(), 
                transaction.getAmount(), updatedSource.getBalance());
        
        return updatedSource;
    }
    
    private Account executeCredit(Account destination, Transaction transaction) {
        Account updatedDest = destination.credit(transaction.getAmount());
        
        LedgerEntry creditEntry = LedgerEntry.builder()
                .transactionId(transaction.getTransactionId())
                .accountId(destination.getAccountId())
                .entryType(EntryType.CREDIT)
                .amount(transaction.getAmount())
                .balanceAfter(updatedDest.getBalance())
                .createdAt(Instant.now())
                .build();
        
        ledgerEntryRepository.save(creditEntry);
        
        log.debug("Created CREDIT entry: txId={}, accountId={}, amount={}, balanceAfter={}", 
                transaction.getTransactionId(), destination.getAccountId(), 
                transaction.getAmount(), updatedDest.getBalance());
        
        return updatedDest;
    }
    
    private void publishTransferEvent(Transaction transaction, TransferRequest request) {
        try {
            eventPublisher.publishTransferCompleted(
                    transaction.getTransactionId(),
                    request.getSourceUserId(),
                    request.getDestinationUserId(),
                    transaction.getAmount().toString(),
                    transaction.getCurrency()
            );
        } catch (Exception e) {
            log.error("Failed to publish transfer event, will be retried by outbox publisher: txId={}", 
                    transaction.getTransactionId(), e);
            // Event will be published by outbox pattern - don't fail the transaction
        }
    }
}
