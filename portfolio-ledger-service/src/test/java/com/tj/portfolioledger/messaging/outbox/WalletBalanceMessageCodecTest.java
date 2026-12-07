package com.tj.portfolioledger.messaging.outbox;

import com.tj.common.event.WalletMessages;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WalletBalanceMessageCodecTest {

    private final WalletBalanceMessageCodec codec = new WalletBalanceMessageCodec();

    @Test
    void roundTripsExactDecimalStringsAndVersionZero() {
        var event = event("99999999999999999999.99999999", "0.00000001", 0);
        assertEquals(event, codec.decode(codec.encode(event)));
        assertTrue(codec.encode(event).contains("\"locked\":\"0.00000001\""));
    }

    @Test
    void rejectsUnsupportedMetadataAndMalformedBalances() {
        for (String amount : new String[]{"-1.00000000", "1", "1.000000001", "NaN", "100000000000000000000.00000000"}) {
            assertThrows(IllegalArgumentException.class, () -> codec.encode(event(amount, "0.00000000", 1)));
        }

        assertThrows(IllegalArgumentException.class, () -> codec.encode(event("0.00000000", "0.00000000", -1)));
        String valid = codec.encode(event("1.00000000", "0.00000000", 1));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(valid.replace("\"schemaVersion\":1", "\"schemaVersion\":2")));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(valid.replace("WalletBalanceChanged", "OrderPlaced")));
    }

    @Test
    void rejectsMissingFieldsDuplicatePropertiesUnknownFieldsAndNumericAmounts() {
        String valid = codec.encode(event("1.00000000", "0.00000000", 0));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(valid.replace(",\"walletVersion\":0", "")));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(valid.replace("\"walletVersion\":0", "\"walletVersion\":0,\"walletVersion\":1")));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(valid.replace("\"walletVersion\":0", "\"walletVersion\":0,\"unknown\":1")));
        assertThrows(IllegalArgumentException.class, () -> codec.decode(valid.replace("\"available\":\"1.00000000\"", "\"available\":1.00000000")));
    }

    private WalletMessages.BalanceChanged event(String available, String locked, long version) {
        return new WalletMessages.BalanceChanged(UUID.randomUUID(), WalletMessages.BALANCE_CHANGED, 1,
                UUID.randomUUID(), UUID.randomUUID(), "USDT", available, locked, version, Instant.parse("2026-12-07T10:00:00Z"));
    }
}
