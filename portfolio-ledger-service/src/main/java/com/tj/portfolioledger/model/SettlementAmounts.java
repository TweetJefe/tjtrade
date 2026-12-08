package com.tj.portfolioledger.model;

import com.tj.messaging.TradingDecimalRules;

import java.math.BigDecimal;
import java.math.RoundingMode;

public final class SettlementAmounts {

    private SettlementAmounts() {
    }

    public static FillAmounts forFill(BigDecimal buyLimit, BigDecimal sellLimit, BigDecimal price, BigDecimal quantity) {
        TradingDecimalRules.requirePrice(buyLimit);
        TradingDecimalRules.requirePrice(sellLimit);
        TradingDecimalRules.requirePrice(price);
        TradingDecimalRules.requireQuantity(quantity);

        if (price.compareTo(buyLimit) > 0 || price.compareTo(sellLimit) < 0) {
            throw new IllegalArgumentException("Execution price must satisfy both order limits");
        }

        BigDecimal reserved = exact(buyLimit.multiply(quantity));
        BigDecimal quote = exact(price.multiply(quantity));

        return new FillAmounts(exact(quantity), quote, reserved, exact(reserved.subtract(quote)));
    }

    public static BigDecimal remainingBuyReservation(BigDecimal buyLimit, BigDecimal remainingQuantity) {
        TradingDecimalRules.requirePrice(buyLimit);
        TradingDecimalRules.requireRemainingQuantity(remainingQuantity);

        return exact(buyLimit.multiply(remainingQuantity));
    }

    public static BigDecimal remainingSellReservation(BigDecimal remainingQuantity) {
        TradingDecimalRules.requireRemainingQuantity(remainingQuantity);

        return exact(remainingQuantity);
    }

    private static BigDecimal exact(BigDecimal value) {
        return value.setScale(TradingDecimalRules.WALLET_SCALE, RoundingMode.UNNECESSARY);
    }

    public record FillAmounts(
            BigDecimal baseQuantity,
            BigDecimal quoteAmount,
            BigDecimal buyerReservationDebit,
            BigDecimal buyerPriceImprovement
    ) {
    }
}
