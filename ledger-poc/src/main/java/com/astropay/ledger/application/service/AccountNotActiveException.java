package com.astropay.ledger.application.service;

import java.util.UUID;

public class AccountNotActiveException extends RuntimeException {
    public AccountNotActiveException(UUID accountId) {
        super("Account is not active: " + accountId);
    }
}
