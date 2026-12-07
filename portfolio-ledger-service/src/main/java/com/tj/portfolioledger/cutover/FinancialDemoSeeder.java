package com.tj.portfolioledger.cutover;

import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.UUID;

public class FinancialDemoSeeder {

    public void seed(Connection connection, String password) throws SQLException {
        if (password == null || password.isBlank()) {
            throw new IllegalArgumentException("TJTRADE_DEMO_PASSWORD is required for demo users");
        }
        connection.setAutoCommit(false);

        try (var statement = connection.createStatement()) {
            statement.execute("set local lock_timeout = '10s'");
            statement.execute("set local statement_timeout = '30s'");
            var tables = new ArrayList<String>();

            try (var rows = statement.executeQuery("""
                    select schemaname, tablename from pg_tables
                    where schemaname = current_schema()
                      and tablename not in ('databasechangelog', 'databasechangeloglock')
                    order by tablename
                    """)) {
                while (rows.next()) {
                    tables.add(quote(rows.getString(1)) + "." + quote(rows.getString(2)));
                }
            }
            if (tables.isEmpty()) {
                throw new IllegalArgumentException("Apply the application migrations to a fresh demo database first");
            }
            statement.execute("lock table " + String.join(", ", tables) + " in access exclusive mode");

            for (String table : tables) {
                try (var rows = statement.executeQuery("select exists(select 1 from " + table + ")")) {
                    rows.next();
                    if (rows.getBoolean(1)) {
                        throw new IllegalArgumentException("Demo seeding requires an empty application schema");
                    }
                }
            }

            var encoder = new BCryptPasswordEncoder();
            UUID alice = user(connection, "alice", encoder.encode(password));
            UUID bob = user(connection, "bob", encoder.encode(password));
            wallet(connection, alice, "USDT", "1000");
            wallet(connection, alice, "BTC", "2");
            wallet(connection, bob, "USDT", "500");
            wallet(connection, bob, "ETH", "1");
            connection.commit();
        } catch (SQLException | RuntimeException exception) {
            connection.rollback();
            throw exception;
        }
    }

    private UUID user(Connection connection, String name, String passwordHash) throws SQLException {
        UUID userId = identity("demo:user:" + name);
        try (var statement = connection.prepareStatement("""
                insert into users (id, email, password_hash, username)
                values (?, ?, ?, ?)
                """)) {
            statement.setObject(1, userId);
            statement.setString(2, name + ".demo@tjtrade.local");
            statement.setString(3, passwordHash);
            statement.setString(4, name);
            statement.executeUpdate();
        }

        return userId;
    }

    private void wallet(Connection connection, UUID userId, String currency, String available) throws SQLException {
        UUID walletId = identity("tjtrade:wallet:" + userId + ":" + currency);
        try (var account = connection.prepareStatement("""
                insert into accounts (id, user_id, currency, balance, reserved_balance)
                values (?, ?, ?, ?, 0)
                """);
             var wallet = connection.prepareStatement("""
                insert into wallet_balances (id, user_id, currency, available, locked)
                values (?, ?, ?, ?, 0)
                """)) {
            account.setObject(1, identity("demo:account:" + userId + ":" + currency));
            account.setObject(2, userId);
            account.setString(3, currency);
            account.setBigDecimal(4, new BigDecimal(available));
            account.executeUpdate();
            wallet.setObject(1, walletId);
            wallet.setObject(2, userId);
            wallet.setString(3, currency);
            wallet.setBigDecimal(4, new BigDecimal(available));
            wallet.executeUpdate();
        }
    }

    private UUID identity(String value) {
        return UUID.nameUUIDFromBytes(value.getBytes(StandardCharsets.UTF_8));
    }

    private String quote(String value) {
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }
}
