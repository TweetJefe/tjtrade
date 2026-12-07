package com.tj.portfolioledger.cutover;

import com.tj.portfolioledger.cutover.FinancialCutoverData.*;
import com.tj.portfolioledger.enums.WalletAsset;
import com.tj.portfolioledger.model.WalletAmounts;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

public class FinancialReconciliation {

    public List<InitialBalance> plan(Snapshot snapshot, List<Decision> decisions) {
        var choices = new HashMap<Key, Decision>();

        for (var decision : decisions) {
            if (choices.put(decision.key(), decision) != null) {
                throw new IllegalArgumentException("Duplicate decision for a financial key");
            }
        }

        var sourceKeys = new HashSet<Key>();
        var walletIds = new HashSet<UUID>();
        snapshot.rows().forEach(row -> {
            sourceKeys.add(row.key());
            if (row.ledger() != null) {
                walletIds.add(row.ledger().walletId());
            }
        });

        if (!sourceKeys.equals(choices.keySet())) {
            throw new IllegalArgumentException("Decisions must cover every financial key exactly once");
        }

        var result = new ArrayList<InitialBalance>();
        var plannedIds = new HashSet<UUID>();

        for (var row : snapshot.rows()) {
            var decision = choices.get(row.key());

            if (!fingerprint(row).equals(decision.sourceFingerprint())) {
                throw new IllegalArgumentException("Financial source changed; regenerate and review the report");
            }

            if (decision.choice() == null || decision.reason() == null || decision.reason().isBlank()) {
                throw new IllegalArgumentException("Every key requires an explicit decision and its reason");
            }

            if (!row.userExists()) {
                throw new IllegalArgumentException("A financial key has no user; resolve it before cutover");
            }

            WalletAsset asset = WalletAsset.fromCode(row.key().currency());
            BigDecimal available;
            BigDecimal locked;

            if (decision.choice() == Choice.EXPLICIT) {
                available = balance(asset, decision.initialAvailable());
                locked = balance(asset, decision.initialLocked());
            } else {
                if (!decision.initialAvailable().isBlank() || !decision.initialLocked().isBlank()) {
                    throw new IllegalArgumentException("Explicit amounts are only allowed for EXPLICIT decisions");
                }

                if (decision.choice() == Choice.KEEP_LEDGER) {
                    if (row.ledger() == null) {
                        throw new IllegalArgumentException("KEEP_LEDGER requires an existing wallet");
                    }
                    available = balance(asset, row.ledger().available());
                    locked = balance(asset, row.ledger().locked());
                } else {
                    if (row.legacy() == null) {
                        throw new IllegalArgumentException("USE_LEGACY requires an existing account");
                    }
                    available = balance(asset, row.legacy().available());
                    locked = balance(asset, row.legacy().locked());
                }
            }

            BigDecimal reservations = activeRemaining(row);
            if (locked.compareTo(reservations) != 0) {
                throw new IllegalArgumentException("Initial locked amount must match active remaining reservations; resolve reservation history first");
            }

            UUID walletId = targetWalletId(row);
            if ((row.ledger() == null && walletIds.contains(walletId)) || !plannedIds.add(walletId)) {
                throw new IllegalArgumentException("Proposed wallet identity conflicts with another wallet");
            }

            result.add(new InitialBalance(row.key(), row.legacy() == null ? null : row.legacy().accountId(),
                    walletId, available.toPlainString(), locked.toPlainString(), reservations.toPlainString(),
                    decision.choice(), decision.reason(), decision.sourceFingerprint()));
        }

        return List.copyOf(result);
    }

    public UUID targetWalletId(Row row) {
        if (row.ledger() != null) {
            return row.ledger().walletId();
        }

        return UUID.nameUUIDFromBytes(("tjtrade:wallet:" + row.key().userId() + ":" + row.key().currency())
                .getBytes(StandardCharsets.UTF_8));
    }

    public BigDecimal activeRemaining(Row row) {
        WalletAsset asset = WalletAsset.fromCode(row.key().currency());
        BigDecimal total = BigDecimal.ZERO;

        for (var reservation : row.reservations()) {
            BigDecimal amount = WalletAmounts.requirePositive(asset, new BigDecimal(reservation.amount()));
            BigDecimal remaining = balance(asset, reservation.remainingAmount());
            if (remaining.compareTo(amount) > 0
                    || !List.of("ACTIVE", "CONSUMED", "RELEASED").contains(reservation.status())) {
                throw new IllegalArgumentException("Invalid reservation history; resolve it before cutover");
            }
            if ("ACTIVE".equals(reservation.status())) {
                total = total.add(remaining);
            }
        }

        return WalletAmounts.requireBalance(asset, total);
    }

    public List<String> issues(Row row) {
        var issues = new ArrayList<String>();
        if (!row.userExists()) {
            issues.add("MISSING_USER");
        }
        if (row.legacy() != null && !validBalances(row.key().currency(), row.legacy().available(), row.legacy().locked())) {
            issues.add("INVALID_LEGACY_BALANCES_OR_ASSET");
        }
        if (row.ledger() != null && !validBalances(row.key().currency(), row.ledger().available(), row.ledger().locked())) {
            issues.add("INVALID_LEDGER_BALANCES_OR_ASSET");
        }

        try {
            BigDecimal active = activeRemaining(row);
            if (row.ledger() != null && new BigDecimal(row.ledger().locked()).compareTo(active) != 0) {
                issues.add("LEDGER_LOCKED_RESERVATION_MISMATCH");
            }
            if (row.legacy() != null && new BigDecimal(row.legacy().locked()).compareTo(active) != 0) {
                issues.add("LEGACY_LOCKED_RESERVATION_MISMATCH");
            }
        } catch (IllegalArgumentException exception) {
            issues.add("INVALID_RESERVATIONS_OR_ASSET");
        }
        if (row.reservations().stream().anyMatch(reservation -> !"ACTIVE".equals(reservation.status())
                && !"0.00000000".equals(reservation.remainingAmount()))) {
            issues.add("CLOSED_RESERVATION_HAS_REMAINDER_REVIEW_REQUIRED");
        }

        return List.copyOf(issues);
    }

    public String classification(Row row) {
        if (row.legacy() == null) {
            return row.ledger() == null ? "RESERVATIONS_ONLY" : "LEDGER_ONLY";
        }
        if (row.ledger() == null) {
            return "LEGACY_ONLY";
        }
        try {
            boolean same = new BigDecimal(row.legacy().available()).compareTo(new BigDecimal(row.ledger().available())) == 0
                    && new BigDecimal(row.legacy().locked()).compareTo(new BigDecimal(row.ledger().locked())) == 0;
            return same ? "MATCHED" : "DIVERGENT";
        } catch (IllegalArgumentException exception) {
            return "DIVERGENT";
        }
    }

    public String fingerprint(Row row) {
        var fields = new ArrayList<String>();
        fields.add(row.key().userId().toString());
        fields.add(row.key().currency());
        fields.add(Boolean.toString(row.userExists()));
        fields.add(row.legacy() == null ? "" : row.legacy().toString());
        fields.add(row.ledger() == null ? "" : row.ledger().toString());
        row.reservations().forEach(reservation -> fields.add(reservation.toString()));

        return hash(fields);
    }

    public String snapshotFingerprint(Snapshot snapshot) {
        var fields = new ArrayList<String>();
        fields.add(snapshot.database());
        fields.add(snapshot.schema());
        snapshot.rows().forEach(row -> fields.add(fingerprint(row)));

        return hash(fields);
    }

    private String hash(List<String> fields) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            for (String field : fields) {
                byte[] bytes = field.getBytes(StandardCharsets.UTF_8);
                digest.update(java.nio.ByteBuffer.allocate(4).putInt(bytes.length).array());
                digest.update(bytes);
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    private BigDecimal balance(WalletAsset asset, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("A selected initial balance is missing");
        }

        return WalletAmounts.requireBalance(asset, new BigDecimal(value));
    }

    private boolean validBalances(String currency, String available, String locked) {
        try {
            WalletAsset asset = WalletAsset.fromCode(currency);
            balance(asset, available);
            balance(asset, locked);
            return true;
        } catch (IllegalArgumentException exception) {
            return false;
        }
    }
}
