package com.tj.messaging;

import com.tj.common.event.OrderCancellationRequested;
import com.tj.common.event.TradingMessages;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class OrderCancellationMessageCodecTest {
    private final OrderCancellationMessageCodec codec = new OrderCancellationMessageCodec();

    @Test
    void commandRoundTripPreservesIdentityTimeAndCanonicalHash() {
        var command = command();
        String json = codec.encode(command);
        assertEquals(command, codec.decode(json));
        String reordered = JsonMapper.builder().build().writerWithDefaultPrettyPrinter().writeValueAsString(command);
        assertEquals(codec.payloadHash(json), codec.payloadHash(reordered));
        assertEquals(64, codec.payloadHash(json).length());
        assertEquals(json, codec.canonicalize(reordered));
    }

    @Test
    void rejectsMalformedMissingUnknownDuplicateAndCoercedFields() {
        String valid = codec.encode(command());
        for (String invalid : List.of("{}", "null",
                valid.replace("\"schemaVersion\":1", "\"schemaVersion\":2"),
                valid.replace("\"schemaVersion\":1", "\"schemaVersion\":null"),
                valid.replace("\"schemaVersion\":1,", ""),
                valid.replace("\"schemaVersion\":1", "\"schemaVersion\":\"1\""),
                valid.replace("\"sequence\":7", "\"sequence\":7.5"),
                valid.replace("\"sequence\":7", "\"sequence\":0"),
                valid.replace("\"sequence\":7", "\"sequence\":7,\"sequence\":7"),
                valid.replace("\"sequence\":7", "\"sequence\":7,\"unexpected\":true"),
                valid.replace("OrderCancellationRequested", "OrderCancelled"),
                valid.replace("matching.commands", "matching.other"),
                valid.replace("\"orderId\":", "\"unexpectedId\":"))) {
            assertNotEquals(valid, invalid);
            assertThrows(IllegalArgumentException.class, () -> codec.decode(invalid), invalid);
        }
    }

    @Test
    void rejectsConflictingCorrelationSymbolAndTimestamp() {
        var command = command();
        String valid = codec.encode(command);
        for (String invalid : List.of(
                valid.replace("\"correlationId\":\"" + command.correlationId(), "\"correlationId\":\"" + UUID.randomUUID()),
                valid.replace("\"aggregateKey\":\"BTC_USDT\"", "\"aggregateKey\":\"ETH_USDT\""),
                valid.replace("\"aggregateKey\":\"BTC_USDT\"", "\"aggregateKey\":null"),
                valid.replace("\"occurredAt\":\"2026-12-10T12:00:00.123456Z\"", "\"occurredAt\":\"2026-12-10T12:00:01Z\""),
                valid.replace("BTC_USDT", "BTC_BTC"))) {
            assertNotEquals(valid, invalid);
            assertThrows(IllegalArgumentException.class, () -> codec.decode(invalid));
        }
    }

    private TradingMessages.Envelope<OrderCancellationRequested> command() {
        UUID cancellationId = UUID.randomUUID();
        Instant time = Instant.parse("2026-12-10T12:00:00.123456Z");
        return new TradingMessages.Envelope<>(UUID.randomUUID(), TradingMessages.ORDER_CANCELLATION_REQUESTED,
                TradingMessages.SCHEMA_VERSION, TradingMessages.MATCHING_COMMANDS, "BTC_USDT", 7,
                cancellationId, time, new OrderCancellationRequested(cancellationId, UUID.randomUUID(),
                UUID.randomUUID(), "BTC_USDT", time));
    }
}
