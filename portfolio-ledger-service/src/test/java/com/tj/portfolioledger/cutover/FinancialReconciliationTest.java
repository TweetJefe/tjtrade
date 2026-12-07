package com.tj.portfolioledger.cutover;

import com.tj.portfolioledger.cutover.FinancialCutoverData.*;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class FinancialReconciliationTest {

    private final FinancialReconciliation reconciliation = new FinancialReconciliation();

    @Test
    void equalCopiesAreSelectedOnceAndExistingWalletIdentityIsPreserved() {
        Row row = row("100", "100", "0");
        var plan = reconciliation.plan(snapshot(row), List.of(decision(row, Choice.KEEP_LEDGER, "", "")));

        assertEquals("100.00000000", plan.getFirst().available());
        assertEquals(row.ledger().walletId(), plan.getFirst().walletId());
        assertNotEquals(row.legacy().accountId(), plan.getFirst().walletId());
    }

    @Test
    void divergentSourcesRequireAnExplicitChoiceAndSupportReviewedCustomAmounts() {
        Row row = row("100", "40", "0");
        assertEquals("DIVERGENT", reconciliation.classification(row));
        assertEquals("100.00000000", reconciliation.plan(snapshot(row),
                List.of(decision(row, Choice.USE_LEGACY, "", ""))).getFirst().available());
        assertEquals("40.00000000", reconciliation.plan(snapshot(row),
                List.of(decision(row, Choice.KEEP_LEDGER, "", ""))).getFirst().available());
        assertEquals("75.00000000", reconciliation.plan(snapshot(row),
                List.of(decision(row, Choice.EXPLICIT, "75", "0"))).getFirst().available());
    }

    @Test
    void lockedMustEqualActiveRemainingAndClosedReservationsAreExcluded() {
        Row source = row("100", "100", "50");
        var row = new Row(source.key(), true, source.legacy(), source.ledger(), List.of(
                reservation("100", "30", "ACTIVE"), reservation("40", "20", "ACTIVE"),
                reservation("200", "0", "CONSUMED"), reservation("100", "99", "RELEASED")));
        assertEquals("50.00000000", reconciliation.activeRemaining(row).toPlainString());
        assertEquals("50.00000000", reconciliation.plan(snapshot(row),
                List.of(decision(row, Choice.KEEP_LEDGER, "", ""))).getFirst().locked());
        assertThrows(IllegalArgumentException.class, () -> reconciliation.plan(snapshot(row),
                List.of(decision(row, Choice.EXPLICIT, "100", "49"))));
        assertTrue(reconciliation.issues(row).contains("CLOSED_RESERVATION_HAS_REMAINDER_REVIEW_REQUIRED"));
    }

    @Test
    void allKeysAndReasonsAreRequiredAndSourceChangesInvalidateDecisions() {
        Row row = row("100", "100", "0");
        var valid = decision(row, Choice.KEEP_LEDGER, "", "");
        assertThrows(IllegalArgumentException.class, () -> reconciliation.plan(snapshot(row), List.of()));
        assertThrows(IllegalArgumentException.class, () -> reconciliation.plan(snapshot(row), List.of(valid, valid)));
        assertThrows(IllegalArgumentException.class, () -> reconciliation.plan(snapshot(row),
                List.of(new Decision(row.key(), valid.sourceFingerprint(), null, "", "", ""))));
        var changed = new Row(row.key(), true, row.legacy(),
                new Wallet(row.ledger().walletId(), "101", "0", 1, "created", "changed"), List.of());
        assertThrows(IllegalArgumentException.class, () -> reconciliation.plan(snapshot(changed), List.of(valid)));
        assertThrows(IllegalArgumentException.class, () -> reconciliation.plan(snapshot(row),
                List.of(new Decision(row.key(), valid.sourceFingerprint(), Choice.KEEP_LEDGER, "", "", " "))));
    }

    @Test
    void missingWalletGetsAStableDistinctIdentityAndCannotUseLedgerChoice() {
        Row source = row("100", "100", "0");
        var row = new Row(source.key(), true, source.legacy(), null, List.of());
        assertEquals("LEGACY_ONLY", reconciliation.classification(row));
        var first = reconciliation.plan(snapshot(row), List.of(decision(row, Choice.USE_LEGACY, "", ""))).getFirst();
        var second = reconciliation.plan(snapshot(row), List.of(decision(row, Choice.USE_LEGACY, "", ""))).getFirst();
        assertEquals(first.walletId(), second.walletId());
        assertNotEquals(source.legacy().accountId(), first.walletId());
        assertThrows(IllegalArgumentException.class, () -> reconciliation.plan(snapshot(row),
                List.of(decision(row, Choice.KEEP_LEDGER, "", ""))));
    }

    @Test
    void invalidAmountsUnsupportedAssetsAndInvalidReservationsAreNotSilentlyRepaired() {
        Row row = row("100", "100", "0");
        for (String amount : new String[]{"-1", "NaN", "0.000000001", "100000000000000000000"}) {
            assertThrows(IllegalArgumentException.class, () -> reconciliation.plan(snapshot(row),
                    List.of(decision(row, Choice.EXPLICIT, amount, "0"))));
        }
        var unsupported = new Row(new Key(row.key().userId(), "USD"), true, row.legacy(), row.ledger(), List.of());
        assertThrows(IllegalArgumentException.class, () -> reconciliation.plan(snapshot(unsupported),
                List.of(decision(unsupported, Choice.KEEP_LEDGER, "", ""))));
        var invalidReservation = new Row(row.key(), true, row.legacy(), row.ledger(),
                List.of(reservation("NaN", "0", "ACTIVE")));
        assertThrows(IllegalArgumentException.class, () -> reconciliation.plan(snapshot(invalidReservation),
                List.of(decision(invalidReservation, Choice.KEEP_LEDGER, "", ""))));
    }

    private Row row(String oldAvailable, String available, String locked) {
        return new Row(new Key(UUID.randomUUID(), "USDT"), true,
                new Account(UUID.randomUUID(), oldAvailable, locked, "created", "updated"),
                new Wallet(UUID.randomUUID(), available, locked, 0, "created", "updated"), List.of());
    }

    private Snapshot snapshot(Row row) {
        return new Snapshot("test", "public", "snapshot", List.of(row));
    }

    private Decision decision(Row row, Choice choice, String available, String locked) {
        return new Decision(row.key(), reconciliation.fingerprint(row), choice, available, locked, "Reviewed fixture");
    }

    private Reservation reservation(String amount, String remaining, String status) {
        return new Reservation(UUID.randomUUID(), amount, remaining, status, "created", "updated");
    }
}
