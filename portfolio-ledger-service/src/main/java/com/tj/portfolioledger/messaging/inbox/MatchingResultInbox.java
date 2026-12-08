package com.tj.portfolioledger.messaging.inbox;

import java.util.UUID;

public final class MatchingResultInbox {

    public static final String CONSUMER = "ledger-matching-results-v1";

    private MatchingResultInbox() {
    }

    public enum Outcome {
        RECEIVED,
        ALREADY_RECEIVED,
        ALREADY_APPLIED
    }

    public record Result(
            UUID eventId,
            Outcome outcome
    ) {
    }
}
