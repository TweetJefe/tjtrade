package com.tj.portfolioledger.cutover;

import com.tj.portfolioledger.cutover.FinancialCutoverData.*;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public class FinancialCutoverFiles {

    private static final List<String> DECISION_HEADER = List.of("userId", "currency", "sourceFingerprint",
            "decision", "initialAvailable", "initialLocked", "reason");
    private final FinancialReconciliation reconciliation = new FinancialReconciliation();

    public void report(Path directory, Snapshot snapshot) throws IOException {
        StringBuilder report = new StringBuilder(csv("userId", "currency", "classification", "accountId", "walletId",
                "proposedWalletId", "legacyAvailable", "legacyLocked", "ledgerAvailable", "ledgerLocked",
                "ledgerWalletVersion", "activeReservationCount", "activeRemaining", "availableDifference",
                "lockedDifference", "ledgerLockedMinusReservations", "issues", "sourceFingerprint"));
        StringBuilder decisions = new StringBuilder(csv(DECISION_HEADER.toArray(String[]::new)));
        StringBuilder reservations = new StringBuilder(csv("userId", "currency", "orderId", "amount", "remainingAmount",
                "status", "createdAt", "updatedAt"));

        for (Row row : snapshot.rows()) {
            Account legacy = row.legacy();
            Wallet ledger = row.ledger();
            String active = "";
            try {
                active = reconciliation.activeRemaining(row).toPlainString();
            } catch (IllegalArgumentException ignored) {
                // Raw reservation values remain visible in the detail report for manual resolution.
            }
            String oldAvailable = legacy == null ? "" : legacy.available();
            String oldLocked = legacy == null ? "" : legacy.locked();
            String available = ledger == null ? "" : ledger.available();
            String locked = ledger == null ? "" : ledger.locked();
            String fingerprint = reconciliation.fingerprint(row);
            report.append(csv(row.key().userId().toString(), row.key().currency(), reconciliation.classification(row),
                    legacy == null ? "" : legacy.accountId().toString(), ledger == null ? "" : ledger.walletId().toString(),
                    reconciliation.targetWalletId(row).toString(), oldAvailable, oldLocked, available, locked,
                    ledger == null ? "" : Long.toString(ledger.version()),
                    Long.toString(row.reservations().stream().filter(value -> "ACTIVE".equals(value.status())).count()),
                    active, difference(available, oldAvailable), difference(locked, oldLocked), difference(locked, active),
                    String.join("|", reconciliation.issues(row)), fingerprint));
            decisions.append(csv(row.key().userId().toString(), row.key().currency(), fingerprint, "", "", "", ""));

            for (Reservation reservation : row.reservations()) {
                reservations.append(csv(row.key().userId().toString(), row.key().currency(),
                        reservation.orderId().toString(), reservation.amount(), reservation.remainingAmount(),
                        reservation.status(), reservation.createdAt(), reservation.updatedAt()));
            }
        }

        write(directory.resolve("reconciliation.csv"), report.toString());
        write(directory.resolve("decisions.csv"), decisions.toString());
        write(directory.resolve("reservations.csv"), reservations.toString());
        metadata(directory, snapshot);
    }

    public void plan(Path directory, Snapshot snapshot, List<InitialBalance> plan) throws IOException {
        var balances = new StringBuilder(csv("userId", "currency", "walletId", "initialAvailable", "initialLocked",
                "activeRemaining", "decision", "reason", "sourceFingerprint"));
        var mapping = new StringBuilder(csv("accountId", "walletId", "userId", "currency", "walletAlreadyExists"));

        for (InitialBalance row : plan) {
            balances.append(csv(row.key().userId().toString(), row.key().currency(), row.walletId().toString(),
                    row.available(), row.locked(), row.activeReservations(), row.decision().name(),
                    row.reason(), row.sourceFingerprint()));
            if (row.accountId() != null) {
                mapping.append(csv(row.accountId().toString(), row.walletId().toString(), row.key().userId().toString(),
                        row.key().currency(), Boolean.toString(snapshot.rows().stream()
                                .anyMatch(source -> source.ledger() != null && source.ledger().walletId().equals(row.walletId())))));
            }
        }

        write(directory.resolve("initial-balances.csv"), balances.toString());
        write(directory.resolve("account-wallet-map.csv"), mapping.toString());
        var totals = new java.util.TreeMap<String, BigDecimal[]>();
        for (InitialBalance row : plan) {
            var total = totals.computeIfAbsent(row.key().currency(), ignored ->
                    new BigDecimal[]{BigDecimal.ZERO, BigDecimal.ZERO});
            total[0] = total[0].add(new BigDecimal(row.available()));
            total[1] = total[1].add(new BigDecimal(row.locked()));
        }
        var summary = new StringBuilder(csv("currency", "initialAvailable", "initialLocked", "initialTotal"));
        totals.forEach((currency, total) -> summary.append(csv(currency, total[0].toPlainString(),
                total[1].toPlainString(), total[0].add(total[1]).toPlainString())));
        write(directory.resolve("totals.csv"), summary.toString());
        metadata(directory, snapshot);
    }

    public List<Decision> decisions(Path path) throws IOException {
        List<List<String>> rows = parse(Files.readString(path, StandardCharsets.UTF_8));
        if (rows.isEmpty() || !rows.getFirst().equals(DECISION_HEADER)) {
            throw new IllegalArgumentException("Invalid decisions CSV header");
        }

        var result = new ArrayList<Decision>();
        for (List<String> row : rows.subList(1, rows.size())) {
            if (row.size() != DECISION_HEADER.size()) {
                throw new IllegalArgumentException("Invalid decisions CSV row");
            }
            result.add(new Decision(new Key(UUID.fromString(row.get(0)), row.get(1)), row.get(2),
                    row.get(3).isBlank() ? null : Choice.valueOf(row.get(3)), row.get(4), row.get(5), row.get(6)));
        }

        return List.copyOf(result);
    }

    public void demoDecisions(Path path, Snapshot snapshot) throws IOException {
        var rows = new StringBuilder(csv(DECISION_HEADER.toArray(String[]::new)));
        for (Row row : snapshot.rows()) {
            rows.append(csv(row.key().userId().toString(), row.key().currency(), reconciliation.fingerprint(row),
                    "KEEP_LEDGER", "", "", "Fresh isolated demo; legacy account mirrors the same ledger money."));
        }
        write(path, rows.toString());
    }

    private void metadata(Path directory, Snapshot snapshot) throws IOException {
        write(directory.resolve("snapshot.txt"), "formatVersion=1\n"
                + "generatedAt=" + Instant.now() + "\n"
                + "database=" + snapshot.database() + "\n"
                + "schema=" + snapshot.schema() + "\n"
                + "transactionSnapshot=" + snapshot.transactionSnapshot() + "\n"
                + "sourceFingerprint=" + reconciliation.snapshotFingerprint(snapshot) + "\n"
                + "financialKeys=" + snapshot.rows().size() + "\n"
                + "status=PREPARATION_ONLY_REQUIRES_CONTROLLED_APPLY\n");
    }

    private String difference(String newer, String older) {
        try {
            return new BigDecimal(newer).subtract(new BigDecimal(older)).toPlainString();
        } catch (IllegalArgumentException exception) {
            return "";
        }
    }

    private void write(Path path, String content) throws IOException {
        Files.writeString(path, content, StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
    }

    private String csv(String... fields) {
        var result = new ArrayList<String>();
        for (String field : fields) {
            result.add("\"" + (field == null ? "" : field.replace("\"", "\"\"")) + "\"");
        }
        return String.join(",", result) + "\n";
    }

    private List<List<String>> parse(String content) {
        var rows = new ArrayList<List<String>>();
        var row = new ArrayList<String>();
        var field = new StringBuilder();
        boolean quoted = false;
        boolean closedQuote = false;

        for (int i = 0; i < content.length(); i++) {
            char character = content.charAt(i);
            if (quoted) {
                if (character == '"') {
                    if (i + 1 < content.length() && content.charAt(i + 1) == '"') {
                        field.append('"');
                        i++;
                    } else {
                        quoted = false;
                        closedQuote = true;
                    }
                } else {
                    field.append(character);
                }
            } else if (character == ',' || character == '\n' || character == '\r') {
                row.add(field.toString());
                field.setLength(0);
                closedQuote = false;
                if (character != ',') {
                    rows.add(List.copyOf(row));
                    row.clear();
                    if (character == '\r' && i + 1 < content.length() && content.charAt(i + 1) == '\n') {
                        i++;
                    }
                }
            } else if (character == '"' && field.isEmpty() && !closedQuote) {
                quoted = true;
            } else {
                if (closedQuote || character == '"') {
                    throw new IllegalArgumentException("Malformed CSV quoting");
                }
                field.append(character);
            }
        }

        if (quoted) {
            throw new IllegalArgumentException("Unclosed CSV field");
        }
        if (closedQuote || !field.isEmpty() || !row.isEmpty()) {
            row.add(field.toString());
            rows.add(List.copyOf(row));
        }

        return List.copyOf(rows);
    }
}
