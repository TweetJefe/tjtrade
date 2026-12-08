package com.tj.messaging;

import com.tj.common.event.MatchingResults;
import com.tj.common.event.TradingMessages;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.StreamWriteFeature;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HashSet;
import java.util.HexFormat;

public final class MatchingResultMessageCodec {

    private static final TypeReference<TradingMessages.Envelope<MatchingResults.Batch>> MESSAGE_TYPE =
            new TypeReference<>() {};

    private final JsonMapper mapper = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(StreamWriteFeature.WRITE_BIGDECIMAL_AS_PLAIN)
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .disable(DateTimeFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();

    public TradingMessages.Envelope<MatchingResults.Batch> envelope(MatchingResults.Batch batch, Instant occurredAt) {
        validateBatch(batch);
        var result = new TradingMessages.Envelope<>(batch.eventId(), MatchingResults.MATCHING_COMPLETED,
                MatchingResults.SCHEMA_VERSION, MatchingResults.RESULTS, batch.symbol(), batch.sequence(),
                batch.orderId(), occurredAt, batch);
        validate(result);

        return result;
    }

    public String encode(TradingMessages.Envelope<MatchingResults.Batch> message) {
        validate(message);
        var normalized = new TradingMessages.Envelope<>(message.eventId(), message.eventType(), message.schemaVersion(),
                message.stream(), message.aggregateKey(), message.sequence(), message.correlationId(),
                message.occurredAt(), normalize(message.payload()));

        return mapper.writeValueAsString(normalized);
    }

    public TradingMessages.Envelope<MatchingResults.Batch> decode(String json) {
        try {
            var message = mapper.readValue(json, MESSAGE_TYPE);
            validate(message);

            return message;
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("Invalid matching result envelope", exception);
        }
    }

    public TradingMessages.Envelope<MatchingResults.Batch> decode(String key, String json) {
        var message = decode(json);

        if (!message.aggregateKey().equals(key)) {
            throw new IllegalArgumentException("Matching result market does not match the Kafka key");
        }

        return message;
    }

    public String encodeBatch(MatchingResults.Batch batch) {
        validateBatch(batch);

        return mapper.writeValueAsString(normalize(batch));
    }

    public MatchingResults.Batch decodeBatch(String json) {
        try {
            var batch = mapper.readValue(json, MatchingResults.Batch.class);
            validateBatch(batch);

            return batch;
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("Invalid stored matching result", exception);
        }
    }

    public String canonicalize(String json) {
        return encode(decode(json));
    }

    public String payloadHash(String json) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(canonicalize(json).getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private void validate(TradingMessages.Envelope<MatchingResults.Batch> message) {
        if (message == null || !MatchingResults.MATCHING_COMPLETED.equals(message.eventType())
                || message.schemaVersion() != MatchingResults.SCHEMA_VERSION
                || !MatchingResults.RESULTS.equals(message.stream()) || message.occurredAt() == null) {
            throw new IllegalArgumentException("Invalid matching result metadata");
        }

        validateBatch(message.payload());
        var batch = message.payload();

        if (!batch.eventId().equals(message.eventId()) || !batch.orderId().equals(message.correlationId())
                || !batch.symbol().equals(message.aggregateKey()) || batch.sequence() != message.sequence()) {
            throw new IllegalArgumentException("Matching result envelope conflicts with its batch");
        }
    }

    private void validateBatch(MatchingResults.Batch batch) {
        if (batch == null || batch.commandEventId() == null || batch.orderId() == null || batch.sequence() <= 0
                || batch.fills() == null || !MatchingResultIds.eventId(batch.commandEventId()).equals(batch.eventId())) {
            throw new IllegalArgumentException("Invalid matching result batch");
        }

        TradingDecimalRules.requireSymbol(batch.symbol());
        TradingDecimalRules.requireRemainingQuantity(batch.remainingQuantity());
        var makers = new HashSet<java.util.UUID>();
        Boolean incomingBuy = null;
        java.util.UUID incomingUserId = null;
        BigDecimal originalQuantity = batch.remainingQuantity();

        for (var fill : batch.fills()) {
            if (fill == null || fill.buyOrderId() == null || fill.sellOrderId() == null
                    || fill.buyOrderId().equals(fill.sellOrderId()) || fill.buyerUserId() == null
                    || fill.sellerUserId() == null || fill.executedAt() == null) {
                throw new IllegalArgumentException("Invalid matching fill identity");
            }

            boolean buy = batch.orderId().equals(fill.buyOrderId());

            if ((!buy && !batch.orderId().equals(fill.sellOrderId())) || (incomingBuy != null && incomingBuy != buy)) {
                throw new IllegalArgumentException("All fills must involve the same incoming order and side");
            }

            incomingBuy = buy;
            var userId = buy ? fill.buyerUserId() : fill.sellerUserId();

            if (incomingUserId != null && !incomingUserId.equals(userId)) {
                throw new IllegalArgumentException("Incoming order owner must be identical across fills");
            }

            incomingUserId = userId;
            var makerOrderId = buy ? fill.sellOrderId() : fill.buyOrderId();

            if (!makers.add(makerOrderId)
                    || !MatchingResultIds.tradeId(batch.commandEventId(), makerOrderId).equals(fill.tradeId())) {
                throw new IllegalArgumentException("Duplicate maker or inconsistent trade ID");
            }

            TradingDecimalRules.requirePrice(fill.price());
            TradingDecimalRules.requireQuantity(fill.quantity());
            originalQuantity = originalQuantity.add(fill.quantity());
        }

        TradingDecimalRules.requireQuantity(originalQuantity);
    }

    private MatchingResults.Batch normalize(MatchingResults.Batch batch) {
        var fills = batch.fills().stream()
                .map(fill -> new MatchingResults.Fill(fill.tradeId(), fill.buyOrderId(), fill.sellOrderId(),
                        fill.buyerUserId(), fill.sellerUserId(), decimal(fill.price()), decimal(fill.quantity()), fill.executedAt()))
                .toList();

        return new MatchingResults.Batch(batch.eventId(), batch.commandEventId(), batch.orderId(), batch.symbol(),
                batch.sequence(), decimal(batch.remainingQuantity()), fills);
    }

    private BigDecimal decimal(BigDecimal value) {
        return new BigDecimal(value.stripTrailingZeros().toPlainString());
    }
}
