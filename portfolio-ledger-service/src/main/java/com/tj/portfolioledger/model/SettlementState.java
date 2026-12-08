package com.tj.portfolioledger.model;

import java.math.BigDecimal;
import java.util.UUID;

public final class SettlementState {

    private SettlementState() {
    }

    public record WalletKey(
            UUID userId,
            String asset
    ) implements Comparable<WalletKey> {
        @Override
        public int compareTo(WalletKey other) {
            int owner = userId.toString().compareTo(other.userId.toString());

            return owner == 0 ? asset.compareTo(other.asset) : owner;
        }
    }

    public record Delta(
            BigDecimal available,
            BigDecimal locked
    ) {
        public Delta plus(Delta other) {
            return new Delta(available.add(other.available), locked.add(other.locked));
        }
    }
}
