package com.tj.messaging;

import com.tj.common.event.MatchingResults;
import com.tj.common.event.TradingMessages;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class MatchingResultMessageCodecTest {

    private final MatchingResultMessageCodec codec = new MatchingResultMessageCodec();

    @Test
    void goldenContractPreservesExistingBatchShapeAndDeterministicIds() throws Exception {
        var message = codec.decode("BTC_USDT", fixture());
        var batch = message.payload();
        var fill = batch.fills().getFirst();
        assertEquals(MatchingResults.RESULTS, message.stream());
        assertEquals(7, message.sequence());
        assertEquals(batch.orderId(), message.correlationId());
        assertEquals(MatchingResultIds.eventId(batch.commandEventId()), batch.eventId());
        assertEquals(MatchingResultIds.tradeId(batch.commandEventId(), fill.sellOrderId()), fill.tradeId());
        assertEquals(0, new BigDecimal("90").compareTo(fill.price()));
        assertEquals(Instant.parse("2026-12-08T12:00:00.123456Z"), fill.executedAt());
        assertEquals(codec.canonicalize(fixture()), codec.encode(codec.decode(codec.encode(message))));
        assertEquals(codec.encodeBatch(batch), codec.encodeBatch(codec.decodeBatch(codec.encodeBatch(batch))));
        assertThrows(UnsupportedOperationException.class, () -> batch.fills().clear());
    }

    @Test
    void canonicalHashIgnoresDecimalScaleWhitespaceAndPropertyOrder() throws Exception {
        String original = fixture();
        String alternate = original.replace("90.00000000", "9E1")
                .replace("1.00000000", "1.0").replace("2.00000000", "2.00");
        var batch = codec.decode(original).payload();
        var reordered = new tools.jackson.databind.json.JsonMapper().readTree(alternate).toString();
        assertEquals(codec.payloadHash(original), codec.payloadHash(reordered));
        assertEquals(codec.payloadHash(original), codec.payloadHash(codec.encode(codec.envelope(batch,
                Instant.parse("2026-12-08T12:00:01Z")))));
        assertFalse(codec.encode(codec.decode(original)).contains("90.00000000"));
    }

    @Test
    void rejectsUnknownMissingDuplicateCoercedAndConflictingMetadata() throws Exception {
        String valid = fixture();

        for (String invalid : List.of("{}", "null", valid.replace("\"schemaVersion\": 1", "\"schemaVersion\": 2"),
                valid.replace("\"schemaVersion\": 1", "\"schemaVersion\": 1.5"),
                valid.replace("\"schemaVersion\": 1", "\"schemaVersion\": \"1\""),
                valid.replace("\"schemaVersion\": 1", "\"schemaVersion\": null"),
                valid.replace("\"schemaVersion\": 1,", ""),
                valid.replace("\"schemaVersion\": 1", "\"schemaVersion\": 1, \"schemaVersion\": 1"),
                valid.replace("\"schemaVersion\": 1", "\"unexpected\": true, \"schemaVersion\": 1"),
                valid.replace("MatchingCompleted", "TradeExecuted"), valid.replace("matching.results.v1", "matching.results.v2"),
                valid.replace("\"aggregateKey\": \"BTC_USDT\"", "\"aggregateKey\": \"ETH_USDT\""),
                valid.replace("\"sequence\": 7", "\"sequence\": 0"))) {
            assertThrows(IllegalArgumentException.class, () -> codec.decode(invalid), invalid);
        }

        assertThrows(IllegalArgumentException.class, () -> codec.decode("ETH_USDT", valid));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(valid.replace("90.00000000", "\"90\"")));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(valid.replace("90.00000000", "90.001")));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(valid.replace("1.00000000", "0.0000001")));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(valid.replace("\"executedAt\"", "\"unknownTime\"")));
    }

    @Test
    void emptyAndFullyFilledBatchesAreBothRequiredResults() throws Exception {
        var batch = codec.decode(fixture()).payload();
        var empty = copy(batch, new BigDecimal("3"), List.of());
        var full = copy(batch, BigDecimal.ZERO, batch.fills());
        assertTrue(codec.decodeBatch(codec.encodeBatch(empty)).fills().isEmpty());
        assertEquals(0, codec.decodeBatch(codec.encodeBatch(full)).remainingQuantity().signum());
        assertThrows(IllegalArgumentException.class, () -> codec.encodeBatch(copy(batch, BigDecimal.ZERO, List.of())));
    }

    @Test
    void rejectsDuplicateMakersWrongIdentitiesAndUnrelatedOrders() throws Exception {
        var batch = codec.decode(fixture()).payload();
        var fill = batch.fills().getFirst();
        assertThrows(IllegalArgumentException.class, () -> codec.encodeBatch(copy(batch, batch.remainingQuantity(), List.of(fill, fill))));

        for (var invalid : List.of(
                new MatchingResults.Fill(UUID.randomUUID(), fill.buyOrderId(), fill.sellOrderId(), fill.buyerUserId(), fill.sellerUserId(), fill.price(), fill.quantity(), fill.executedAt()),
                new MatchingResults.Fill(fill.tradeId(), fill.buyOrderId(), fill.buyOrderId(), fill.buyerUserId(), fill.sellerUserId(), fill.price(), fill.quantity(), fill.executedAt()),
                new MatchingResults.Fill(fill.tradeId(), UUID.randomUUID(), fill.sellOrderId(), fill.buyerUserId(), fill.sellerUserId(), fill.price(), fill.quantity(), fill.executedAt()),
                new MatchingResults.Fill(fill.tradeId(), fill.buyOrderId(), fill.sellOrderId(), fill.buyerUserId(), fill.sellerUserId(), fill.price(), BigDecimal.ZERO, fill.executedAt()))) {
            assertThrows(IllegalArgumentException.class, () -> codec.encodeBatch(copy(batch, batch.remainingQuantity(), List.of(invalid))));
        }

        var wrongEvent = new MatchingResults.Batch(UUID.randomUUID(), batch.commandEventId(), batch.orderId(), batch.symbol(),
                batch.sequence(), batch.remainingQuantity(), batch.fills());
        assertThrows(IllegalArgumentException.class, () -> codec.encodeBatch(wrongEvent));
        assertThrows(IllegalArgumentException.class, () -> codec.encodeBatch(copy(batch, new BigDecimal("9999999999"), batch.fills())));
    }

    @Test
    void incomingOwnerAndSideStayConsistentAndFillOrderAffectsHash() throws Exception {
        var batch = codec.decode(fixture()).payload();
        var fill = batch.fills().getFirst();
        UUID maker = UUID.randomUUID();
        var second = new MatchingResults.Fill(MatchingResultIds.tradeId(batch.commandEventId(), maker),
                batch.orderId(), maker, fill.buyerUserId(), UUID.randomUUID(), new BigDecimal("95"),
                BigDecimal.ONE, fill.executedAt());
        var fills = new ArrayList<>(List.of(fill, second));
        String first = codec.encode(codec.envelope(copy(batch, BigDecimal.ONE, fills), Instant.EPOCH));
        java.util.Collections.reverse(fills);
        String reversed = codec.encode(codec.envelope(copy(batch, BigDecimal.ONE, fills), Instant.EPOCH));
        assertNotEquals(codec.payloadHash(first), codec.payloadHash(reversed));

        var wrongOwner = new MatchingResults.Fill(second.tradeId(), second.buyOrderId(), second.sellOrderId(),
                UUID.randomUUID(), second.sellerUserId(), second.price(), second.quantity(), second.executedAt());
        assertThrows(IllegalArgumentException.class, () -> codec.encodeBatch(copy(batch, BigDecimal.ONE, List.of(fill, wrongOwner))));
        var wrongSide = new MatchingResults.Fill(second.tradeId(), maker, batch.orderId(),
                fill.sellerUserId(), fill.buyerUserId(), second.price(), second.quantity(), second.executedAt());
        assertThrows(IllegalArgumentException.class, () -> codec.encodeBatch(copy(batch, BigDecimal.ONE, List.of(fill, wrongSide))));
    }

    @Test
    void selfTradeUsesDistinctOrdersButMayShareTheSameOwner() throws Exception {
        var batch = codec.decode(fixture()).payload();
        var fill = batch.fills().getFirst();
        var self = new MatchingResults.Fill(fill.tradeId(), fill.buyOrderId(), fill.sellOrderId(),
                fill.buyerUserId(), fill.buyerUserId(), fill.price(), fill.quantity(), fill.executedAt());
        var restored = codec.decodeBatch(codec.encodeBatch(copy(batch, batch.remainingQuantity(), List.of(self))));
        assertEquals(restored.fills().getFirst().buyerUserId(), restored.fills().getFirst().sellerUserId());
    }

    private MatchingResults.Batch copy(MatchingResults.Batch batch, BigDecimal remaining, List<MatchingResults.Fill> fills) {
        return new MatchingResults.Batch(batch.eventId(), batch.commandEventId(), batch.orderId(), batch.symbol(), batch.sequence(), remaining, fills);
    }

    private String fixture() throws Exception {
        try (var input = getClass().getResourceAsStream("/matching-result-v1.json")) {
            assertNotNull(input);

            return new String(input.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
