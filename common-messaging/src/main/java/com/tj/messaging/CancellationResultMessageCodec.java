package com.tj.messaging;

import com.tj.common.event.MatchingResults;
import java.time.Instant;
import tools.jackson.databind.cfg.EnumFeature;
import com.tj.common.event.TradingMessages;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

public final class CancellationResultMessageCodec {
    private static final TypeReference<TradingMessages.Envelope<MatchingResults.Cancellation>> MESSAGE_TYPE =
            new TypeReference<>() {};
    private final JsonMapper mapper = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .enable(EnumFeature.FAIL_ON_NUMBERS_FOR_ENUMS)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .disable(DateTimeFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();

    public String encode(TradingMessages.Envelope<MatchingResults.Cancellation> message) {
        validate(message);
        return mapper.writeValueAsString(new TradingMessages.Envelope<>(message.eventId(), message.eventType(),
                message.schemaVersion(), message.stream(), message.aggregateKey(), message.sequence(),
                message.correlationId(), message.occurredAt(), normalize(message.payload())));
    }

    public TradingMessages.Envelope<MatchingResults.Cancellation> decode(String json) {
        try {
            var message = mapper.readValue(json, MESSAGE_TYPE);
            validate(message);
            return message;
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("Invalid cancellation result envelope", exception);
        }
    }

    public TradingMessages.Envelope<MatchingResults.Cancellation> decode(String key, String json) {
        var result = decode(json);
        if (!result.aggregateKey().equals(key)) {
            throw new IllegalArgumentException("Cancellation result market does not match the Kafka key");
        }
        return result;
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

    public TradingMessages.Envelope<MatchingResults.Cancellation> envelope(MatchingResults.Cancellation result, Instant time) {
        validateResult(result);
        var message = new TradingMessages.Envelope<>(result.eventId(), MatchingResults.CANCELLATION_COMPLETED,
                MatchingResults.SCHEMA_VERSION, MatchingResults.RESULTS, result.symbol(), result.sequence(),
                result.cancellationId(), time, result);
        validate(message);
        return message;
    }

    public String encodeResult(MatchingResults.Cancellation result) {
        validateResult(result);
        return mapper.writeValueAsString(normalize(result));
    }

    public MatchingResults.Cancellation decodeResult(String json) {
        try {
            var result = mapper.readValue(json, MatchingResults.Cancellation.class);
            validateResult(result);
            return result;
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("Invalid stored cancellation result", exception);
        }
    }

    private void validate(TradingMessages.Envelope<MatchingResults.Cancellation> message) {
        if (message == null || message.occurredAt() == null
                || message.schemaVersion() != MatchingResults.SCHEMA_VERSION
                || !MatchingResults.RESULTS.equals(message.stream())
                || !MatchingResults.CANCELLATION_COMPLETED.equals(message.eventType())) {
            throw new IllegalArgumentException("Invalid cancellation result metadata");
        }
        validateResult(message.payload());
        var result = message.payload();
        if (!result.eventId().equals(message.eventId()) || !result.cancellationId().equals(message.correlationId())
                || !result.symbol().equals(message.aggregateKey()) || result.sequence() != message.sequence()) {
            throw new IllegalArgumentException("Cancellation result conflicts with its envelope");
        }
    }

    private void validateResult(MatchingResults.Cancellation result) {
        if (result == null || result.commandEventId() == null || result.cancellationId() == null
                || result.orderId() == null || result.userId() == null || result.sequence() <= 0
                || !MatchingResultIds.eventId(result.commandEventId()).equals(result.eventId())
                || result.outcome() == null) {
            throw new IllegalArgumentException("Invalid cancellation result identity");
        }
        TradingDecimalRules.requireSymbol(result.symbol());
        TradingDecimalRules.requireRemainingQuantity(result.cancelledQuantity());
        if (result.outcome() == MatchingResults.CancellationOutcome.CANCELLED
                ? result.reason() != null || result.cancelledQuantity().signum() <= 0
                : result.reason() == null || result.cancelledQuantity().signum() != 0) {
            throw new IllegalArgumentException("Cancellation result outcome, reason and quantity disagree");
        }
    }

    private MatchingResults.Cancellation normalize(MatchingResults.Cancellation result) {
        return new MatchingResults.Cancellation(result.eventId(), result.commandEventId(), result.cancellationId(),
                result.orderId(), result.userId(), result.symbol(), result.sequence(), result.outcome(), result.reason(),
                new java.math.BigDecimal(result.cancelledQuantity().stripTrailingZeros().toPlainString()));
    }
}
