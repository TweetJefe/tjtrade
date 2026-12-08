package com.tj.portfolioledger.exception;

public class MatchingResultInboxException extends RuntimeException {

    private final Reason reason;

    public MatchingResultInboxException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public Reason getReason() {
        return reason;
    }

    public enum Reason {
        EVENT_CONFLICT,
        SEQUENCE_GAP,
        UNKNOWN_COMMAND,
        INCONSISTENT_COMMAND,
        INCONSISTENT_RECEIPT
    }
}
