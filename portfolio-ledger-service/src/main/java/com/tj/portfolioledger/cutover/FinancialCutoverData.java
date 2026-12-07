package com.tj.portfolioledger.cutover;

import java.util.List;
import java.util.UUID;

public final class FinancialCutoverData {

    private FinancialCutoverData() {
    }

    public record Key(
            UUID userId,
            String currency
    ) {
    }

    public record Account(
            UUID accountId,
            String available,
            String locked,
            String createdAt,
            String updatedAt
    ) {
    }

    public record Wallet(
            UUID walletId,
            String available,
            String locked,
            long version,
            String createdAt,
            String updatedAt
    ) {
    }

    public record Reservation(
            UUID orderId,
            String amount,
            String remainingAmount,
            String status,
            String createdAt,
            String updatedAt
    ) {
    }

    public record Row(
            Key key,
            boolean userExists,
            Account legacy,
            Wallet ledger,
            List<Reservation> reservations
    ) {
        public Row {
            reservations = List.copyOf(reservations);
        }
    }

    public record Snapshot(
            String database,
            String schema,
            String transactionSnapshot,
            List<Row> rows
    ) {
        public Snapshot {
            rows = List.copyOf(rows);
        }
    }

    public enum Choice {
        KEEP_LEDGER,
        USE_LEGACY,
        EXPLICIT
    }

    public record Decision(
            Key key,
            String sourceFingerprint,
            Choice choice,
            String initialAvailable,
            String initialLocked,
            String reason
    ) {
    }

    public record InitialBalance(
            Key key,
            UUID accountId,
            UUID walletId,
            String available,
            String locked,
            String activeReservations,
            Choice decision,
            String reason,
            String sourceFingerprint
    ) {
    }
}
