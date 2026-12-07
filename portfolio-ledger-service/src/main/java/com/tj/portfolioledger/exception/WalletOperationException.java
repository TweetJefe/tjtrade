package com.tj.portfolioledger.exception;

public class WalletOperationException extends RuntimeException {

    public enum Reason {
        IDEMPOTENCY_CONFLICT,
        SIMULATOR_DISABLED
    }

    private final Reason reason;

    public WalletOperationException(Reason reason) {
        super(reason.name());
        this.reason = reason;
    }

    public Reason getReason() {
        return reason;
    }
}
