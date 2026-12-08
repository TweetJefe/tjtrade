package com.tj.portfolioledger.model;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SettlementAmountsTest {

    @Test
    void partialBuyReleasesOnlyPriceImprovementAndKeepsTheUnfilledReservation() {
        var first = fill("100", "90", "90", "1");
        var second = fill("100", "95", "95", "0.5");
        var remaining = SettlementAmounts.remainingBuyReservation(decimal("100"), decimal("1.5"));
        assertEquals(decimal("100.00000000"), first.buyerReservationDebit());
        assertEquals(decimal("90.00000000"), first.quoteAmount());
        assertEquals(decimal("10.00000000"), first.buyerPriceImprovement());
        assertEquals(decimal("150.00000000"), remaining);
        assertEquals(decimal("300.00000000"), remaining.add(first.quoteAmount()).add(second.quoteAmount())
                .add(first.buyerPriceImprovement()).add(second.buyerPriceImprovement()));
    }

    @Test
    void incomingSellExecutesAtTheRestingBuyPriceWithoutInventingAQuoteReservation() {
        var amounts = fill("105", "100", "105", "0.25");
        assertEquals(decimal("0.25000000"), amounts.baseQuantity());
        assertEquals(decimal("26.25000000"), amounts.quoteAmount());
        assertEquals(decimal("0.00000000"), amounts.buyerPriceImprovement());
        assertEquals(decimal("0.75000000"), SettlementAmounts.remainingSellReservation(decimal("0.75")));
    }

    @Test
    void fullFillExhaustsTheReservationAndRefundsEveryUnusedQuoteUnit() {
        var amounts = fill("100", "90", "90", "2");
        assertEquals(decimal("200.00000000"), amounts.quoteAmount().add(amounts.buyerPriceImprovement()));
        assertEquals(decimal("0.00000000"), SettlementAmounts.remainingBuyReservation(decimal("100"), BigDecimal.ZERO));
        assertEquals(decimal("0.00000000"), SettlementAmounts.remainingSellReservation(BigDecimal.ZERO));
    }

    @Test
    void smallestTickAndLotTransferExactlyOneWalletUnitWithoutRounding() {
        var amounts = fill("0.01", "0.01", "0.01", "0.000001");
        assertEquals(decimal("0.00000001"), amounts.quoteAmount());
        assertEquals(decimal("0.00000001"), amounts.buyerReservationDebit());
        var maximum = fill("9999999999.99", "9999999999.99", "9999999999.99", "9999999999.999999");
        assertTrue(maximum.quoteAmount().compareTo(decimal("100000000000000000000")) < 0);
        assertEquals(8, maximum.quoteAmount().scale());
    }

    @Test
    void rejectsPricesOutsideLimitsAndAnyOffGridAmounts() {
        assertThrows(IllegalArgumentException.class, () -> fill("100", "90", "101", "1"));
        assertThrows(IllegalArgumentException.class, () -> fill("100", "90", "89", "1"));

        for (String price : List.of("0", "-1", "0.001", "10000000000")) {
            assertThrows(IllegalArgumentException.class, () -> fill(price, "1", "1", "1"));
        }

        for (String quantity : List.of("0", "-1", "0.0000001", "10000000000")) {
            assertThrows(IllegalArgumentException.class, () -> fill("100", "90", "95", quantity));
        }
    }

    private SettlementAmounts.FillAmounts fill(String buy, String sell, String price, String quantity) {
        return SettlementAmounts.forFill(decimal(buy), decimal(sell), decimal(price), decimal(quantity));
    }

    private BigDecimal decimal(String value) {
        return new BigDecimal(value);
    }
}
