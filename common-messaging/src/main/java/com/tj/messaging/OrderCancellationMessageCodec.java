package com.tj.messaging;

import com.tj.common.event.OrderCancellationRequested;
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

public final class OrderCancellationMessageCodec {
    private static final TypeReference<TradingMessages.Envelope<OrderCancellationRequested>> MESSAGE_TYPE =
            new TypeReference<>() {};
    private final JsonMapper mapper = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .disable(DateTimeFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();

    public String encode(TradingMessages.Envelope<OrderCancellationRequested> message) {
        validate(message);
        return mapper.writeValueAsString(message);
    }

    public TradingMessages.Envelope<OrderCancellationRequested> decode(String json) {
        try {
            var message = mapper.readValue(json, MESSAGE_TYPE);
            validate(message);
            return message;
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("Invalid cancellation command envelope", exception);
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

    private void validate(TradingMessages.Envelope<OrderCancellationRequested> message) {
        if (message == null || message.eventId() == null || message.correlationId() == null
                || message.occurredAt() == null || message.sequence() <= 0
                || message.schemaVersion() != TradingMessages.SCHEMA_VERSION
                || !TradingMessages.MATCHING_COMMANDS.equals(message.stream())
                || !TradingMessages.ORDER_CANCELLATION_REQUESTED.equals(message.eventType())) {
            throw new IllegalArgumentException("Invalid cancellation command metadata");
        }
        var payload = message.payload();
        if (payload == null || payload.cancellationId() == null || payload.orderId() == null
                || payload.userId() == null || payload.requestedAt() == null
                || !payload.cancellationId().equals(message.correlationId())
                || !payload.requestedAt().equals(message.occurredAt())
                || !java.util.Objects.equals(message.aggregateKey(), payload.symbol())) {
            throw new IllegalArgumentException("Invalid cancellation command payload");
        }
        TradingDecimalRules.requireSymbol(payload.symbol());
    }
}
