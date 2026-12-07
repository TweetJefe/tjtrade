package com.tj.common.event;

import java.time.Instant;
import java.util.UUID;

public final class WalletMessages {

    public static final String BALANCE_EVENTS = "wallet.balance.events.v1";
    public static final String BALANCE_CHANGED = "WalletBalanceChanged";
    public static final int SCHEMA_VERSION = 1;

    private WalletMessages() {
    }

    public record BalanceChanged(
            UUID eventId,
            String eventType,
            int schemaVersion,
            UUID walletId,
            UUID userId,
            String currency,
            String available,
            String locked,
            long walletVersion,
            Instant occurredAt
    ) {
    }
}
