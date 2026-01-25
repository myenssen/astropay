package com.astropay.ledger.application.service;

public class CurrencyMismatchException extends RuntimeException {
    public CurrencyMismatchException(String sourceCurrency, String destCurrency) {
        super(String.format("Currency mismatch: source=%s, destination=%s", sourceCurrency, destCurrency));
    }
}
