package com.tj.messaging;

import java.math.BigDecimal;

public final class TradingDecimalRules {

    public static final BigDecimal VALUE_UPPER_BOUND = new BigDecimal("10000000000");
    public static final BigDecimal PRICE_TICK = new BigDecimal("0.01");
    public static final BigDecimal QUANTITY_STEP = new BigDecimal("0.000001");
    public static final int WALLET_SCALE = 8;

    private TradingDecimalRules() {
    }

    public static void requirePrice(BigDecimal price) {
        requireValue(price, PRICE_TICK.scale(), false, "Price");
    }

    public static void requireQuantity(BigDecimal quantity) {
        requireValue(quantity, QUANTITY_STEP.scale(), false, "Quantity");
    }

    public static void requireRemainingQuantity(BigDecimal quantity) {
        requireValue(quantity, QUANTITY_STEP.scale(), true, "Remaining quantity");
    }

    public static void requireSymbol(String symbol) {
        if (symbol == null || symbol.length() > 20 || !symbol.matches("[A-Z0-9]+_[A-Z0-9]+")) {
            throw new IllegalArgumentException("Symbol must use the BASE_QUOTE format");
        }

        String[] assets = symbol.split("_", -1);

        if (assets[0].equals(assets[1])) {
            throw new IllegalArgumentException("Base and quote assets must be different");
        }
    }

    private static void requireValue(BigDecimal value, int scale, boolean zeroAllowed, String name) {
        if (value == null || value.signum() < 0 || (!zeroAllowed && value.signum() == 0)
                || value.compareTo(VALUE_UPPER_BOUND) >= 0 || value.stripTrailingZeros().scale() > scale) {
            throw new IllegalArgumentException(name + " is outside the trading grid or supported range");
        }
    }
}
