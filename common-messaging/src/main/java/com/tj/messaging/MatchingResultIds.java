package com.tj.messaging;

import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.UUID;

public final class MatchingResultIds {

    private MatchingResultIds() {
    }

    public static UUID eventId(UUID commandEventId) {
        Objects.requireNonNull(commandEventId, "Command event ID is required");

        return identity("matching-result:" + commandEventId);
    }

    public static UUID tradeId(UUID commandEventId, UUID makerOrderId) {
        Objects.requireNonNull(commandEventId, "Command event ID is required");
        Objects.requireNonNull(makerOrderId, "Maker order ID is required");

        return identity(commandEventId + ":" + makerOrderId);
    }

    private static UUID identity(String value) {
        return UUID.nameUUIDFromBytes(value.getBytes(StandardCharsets.UTF_8));
    }
}
