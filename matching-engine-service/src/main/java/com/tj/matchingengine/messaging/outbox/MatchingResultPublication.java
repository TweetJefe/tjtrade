package com.tj.matchingengine.messaging.outbox;

import java.time.Instant;
import java.util.UUID;

public final class MatchingResultPublication {

    private MatchingResultPublication() {
    }

    public record Cursor(
            String symbol,
            long lastPublishedSequence
    ) {
    }

    public record Event(
            UUID eventId,
            UUID commandEventId,
            String symbol,
            long sequence,
            int schemaVersion,
            String eventType,
            String payload,
            Instant createdAt,
            Instant publishedAt
    ) {
    }

    @FunctionalInterface
    public interface Work {
        void execute(Cursor cursor) throws Exception;
    }
}
