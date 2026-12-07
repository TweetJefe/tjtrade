package com.tj.messaging;

import com.tj.common.event.WalletMessages;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;

public class WalletBalanceMessageCodec {

    private final JsonMapper mapper = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT)
            .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DateTimeFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();

    public String encode(WalletMessages.BalanceChanged event) {
        validate(event);

        return mapper.writeValueAsString(event);
    }

    public WalletMessages.BalanceChanged decode(String json) {
        try {
            var tree = mapper.readTree(json);
            if (tree == null || tree.get("available") == null || !tree.get("available").isString()
                    || tree.get("locked") == null || !tree.get("locked").isString()) {
                throw new IllegalArgumentException("Wallet balances must be JSON decimal strings");
            }

            var event = mapper.treeToValue(tree, WalletMessages.BalanceChanged.class);
            validate(event);

            return event;
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("Invalid wallet balance event", exception);
        }
    }

    private void validate(WalletMessages.BalanceChanged event) {
        if (event == null || event.eventId() == null || event.walletId() == null || event.userId() == null
                || !WalletMessages.BALANCE_CHANGED.equals(event.eventType())
                || event.schemaVersion() != WalletMessages.SCHEMA_VERSION || event.walletVersion() < 0
                || event.occurredAt() == null || event.currency() == null
                || !event.currency().matches("[A-Z][A-Z0-9]{0,19}")
                || !validBalance(event.available()) || !validBalance(event.locked())) {
            throw new IllegalArgumentException("Invalid wallet balance snapshot");
        }
    }

    private boolean validBalance(String value) {
        return value != null && value.matches("(0|[1-9][0-9]{0,19})\\.[0-9]{8}");
    }
}
