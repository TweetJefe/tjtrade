package com.tj.messaging;

import com.tj.common.event.MatchingResults;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class CancellationResultMessageCodecTest {
    private final CancellationResultMessageCodec codec = new CancellationResultMessageCodec();

    @Test
    void successfulResultPreservesAllIdentitiesAndCanonicalDecimals() {
        var result = result(MatchingResults.CancellationOutcome.CANCELLED, null, "2.500000");
        var message = codec.envelope(result, Instant.parse("2026-12-10T12:00:00.123456Z"));
        String json = codec.encode(message);
        var decoded = codec.decode("BTC_USDT", json);
        assertEquals(result.cancellationId(), decoded.correlationId());
        assertEquals(result.orderId(), decoded.payload().orderId());
        assertEquals(result.commandEventId(), decoded.payload().commandEventId());
        assertEquals(result.eventId(), decoded.eventId());
        assertEquals(0, new BigDecimal("2.5").compareTo(decoded.payload().cancelledQuantity()));
        assertEquals(codec.encodeResult(result), codec.encodeResult(codec.decodeResult(codec.encodeResult(result))));
        assertEquals(codec.payloadHash(json), codec.payloadHash(json.replace("2.5", "2.5000")));
        assertThrows(IllegalArgumentException.class, () -> codec.decode("OTHER_USDT", json));
    }

    @Test
    void everyBusinessRejectionHasAnExplicitReasonAndZeroCancelledQuantity() {
        for (var reason : MatchingResults.CancellationReason.values()) {
            var result = result(MatchingResults.CancellationOutcome.REJECTED, reason, "0");
            assertEquals(result, codec.decodeResult(codec.encodeResult(result)));
            assertEquals(result, codec.decode(codec.encode(codec.envelope(result, Instant.now()))).payload());
        }
        assertThrows(IllegalArgumentException.class, () -> codec.encodeResult(result(MatchingResults.CancellationOutcome.CANCELLED, null, "0")));
        assertThrows(IllegalArgumentException.class, () -> codec.encodeResult(result(MatchingResults.CancellationOutcome.CANCELLED, MatchingResults.CancellationReason.ORDER_FILLED, "1")));
        assertThrows(IllegalArgumentException.class, () -> codec.encodeResult(result(MatchingResults.CancellationOutcome.REJECTED, null, "0")));
        assertThrows(IllegalArgumentException.class, () -> codec.encodeResult(result(MatchingResults.CancellationOutcome.REJECTED, MatchingResults.CancellationReason.ORDER_FILLED, "1")));
    }

    @Test
    void invalidMetadataMissingDuplicateUnknownAndCoercedFieldsAreRejected() {
        var result = result(MatchingResults.CancellationOutcome.CANCELLED, null, "2.5");
        String valid = codec.encode(codec.envelope(result, Instant.now()));
        for (String invalid : List.of("{}", "null",
                valid.replace("\"sequence\":2", "\"sequence\":0"),
                valid.replace("\"sequence\":2", "\"sequence\":2.5"),
                valid.replace("\"sequence\":2", "\"sequence\":\"2\""),
                valid.replace("\"schemaVersion\":1", "\"schemaVersion\":null"),
                valid.replace("\"schemaVersion\":1,", ""),
                valid.replace("\"schemaVersion\":1", "\"schemaVersion\":2"),
                valid.replace("\"outcome\":\"CANCELLED\"", "\"outcome\":1"),
                valid.replace("\"outcome\":\"CANCELLED\"", "\"outcome\":\"UNKNOWN\""),
                valid.replace("\"reason\":null,", ""),
                valid.replace("\"cancelledQuantity\":2.5", "\"cancelledQuantity\":0"),
                valid.replace("\"cancelledQuantity\":2.5", "\"cancelledQuantity\":2.0000001"),
                valid.replace("OrderCancellationCompleted", "MatchingCompleted"),
                valid.replace("\"aggregateKey\":\"BTC_USDT\"", "\"aggregateKey\":\"ETH_USDT\""),
                valid.replace("\"correlationId\":\"" + result.cancellationId(), "\"correlationId\":\"" + UUID.randomUUID()),
                valid.replace(result.eventId().toString(), UUID.randomUUID().toString()),
                valid.replace("\"schemaVersion\":1", "\"schemaVersion\":1,\"schemaVersion\":1"),
                valid.replace("\"schemaVersion\":1", "\"schemaVersion\":1,\"extra\":true"))) {
            assertNotEquals(valid, invalid);
            assertThrows(IllegalArgumentException.class, () -> codec.decode(invalid), invalid);
        }
    }

    private MatchingResults.Cancellation result(MatchingResults.CancellationOutcome outcome, MatchingResults.CancellationReason reason, String quantity) {
        UUID commandId = UUID.randomUUID();
        return new MatchingResults.Cancellation(MatchingResultIds.eventId(commandId), commandId, UUID.randomUUID(),
                UUID.randomUUID(), UUID.randomUUID(), "BTC_USDT", 2, outcome, reason, new BigDecimal(quantity));
    }
}
