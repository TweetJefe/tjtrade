package com.tj.portfolioledger.cutover;

import com.tj.portfolioledger.cutover.FinancialCutoverData.*;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.UUID;

public class FinancialSnapshotReader {

    private String timestamp(java.sql.ResultSet result, int column) throws SQLException {
        return result.getObject(column, java.time.OffsetDateTime.class).toInstant().toString();
    }

    public Snapshot read(Connection connection) throws SQLException {
        connection.setReadOnly(true);
        connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
        connection.setAutoCommit(false);

        try {
            Map<Key, Account> accounts = new HashMap<>();
            Map<Key, Wallet> wallets = new HashMap<>();
            Map<Key, List<Reservation>> reservations = new HashMap<>();
            var users = new HashSet<UUID>();
            String database;
            String schema;
            String transactionSnapshot;

            try (var statement = connection.createStatement()) {
                statement.execute("set local statement_timeout = '30s'");
                try (var result = statement.executeQuery("select current_database(), current_schema(), pg_current_snapshot()::text")) {
                    result.next();
                    database = result.getString(1);
                    schema = result.getString(2);
                    transactionSnapshot = result.getString(3);
                }
                try (var result = statement.executeQuery("select id from users")) {
                    while (result.next()) {
                        users.add(result.getObject(1, UUID.class));
                    }
                }
                try (var result = statement.executeQuery("""
                        select id, user_id, currency, balance::text, reserved_balance::text, created_at, updated_at
                        from accounts
                        """)) {
                    while (result.next()) {
                        var key = new Key(result.getObject(2, UUID.class), result.getString(3));
                        var previous = accounts.put(key, new Account(result.getObject(1, UUID.class), result.getString(4), result.getString(5),
                                timestamp(result, 6), timestamp(result, 7)));
                        if (previous != null) {
                            throw new IllegalArgumentException("Duplicate legacy financial key; resolve schema drift before reporting");
                        }
                    }
                }
                try (var result = statement.executeQuery("""
                        select id, user_id, currency, available::text, locked::text, wallet_version, created_at, updated_at
                        from wallet_balances
                        """)) {
                    while (result.next()) {
                        var key = new Key(result.getObject(2, UUID.class), result.getString(3));
                        var previous = wallets.put(key, new Wallet(result.getObject(1, UUID.class), result.getString(4), result.getString(5),
                                result.getLong(6), timestamp(result, 7), timestamp(result, 8)));
                        if (previous != null) {
                            throw new IllegalArgumentException("Duplicate ledger financial key; resolve schema drift before reporting");
                        }
                    }
                }
                try (var result = statement.executeQuery("""
                        select order_id, user_id, asset, amount::text, remaining_amount::text, status, created_at, updated_at
                        from fund_reservation order by order_id
                        """)) {
                    while (result.next()) {
                        var key = new Key(result.getObject(2, UUID.class), result.getString(3));
                        reservations.computeIfAbsent(key, ignored -> new ArrayList<>()).add(
                                new Reservation(result.getObject(1, UUID.class), result.getString(4), result.getString(5),
                                        result.getString(6), timestamp(result, 7), timestamp(result, 8)));
                    }
                }
            }

            var keys = new TreeSet<>(Comparator.comparing(Key::userId).thenComparing(Key::currency));
            keys.addAll(accounts.keySet());
            keys.addAll(wallets.keySet());
            keys.addAll(reservations.keySet());
            var rows = keys.stream().map(key -> new Row(key, users.contains(key.userId()), accounts.get(key),
                    wallets.get(key), reservations.getOrDefault(key, List.of()))).toList();
            connection.commit();

            return new Snapshot(database, schema, transactionSnapshot, rows);
        } catch (SQLException | RuntimeException exception) {
            connection.rollback();
            throw exception;
        }
    }
}
