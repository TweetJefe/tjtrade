package com.tj.integration;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.net.URI;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class DatabasePermissionsIT {

    private static final Path ROOT = Path.of(System.getProperty("project.root"));
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(System.getProperty("postgres.image"));
    private static final UUID USER = UUID.randomUUID();
    private static final UUID WALLET = UUID.randomUUID();
    private static final List<String> FINANCE = List.of("accounts", "wallet_balances", "wallet_operation",
            "orders", "trades", "fund_reservation", "outbox_event", "outbox_sequence",
            "outbox_publish_cursor", "wallet_balance_outbox", "ledger_matching_inbox", "ledger_matching_inbox_cursor", "order_cancellation");

    @BeforeAll
    static void start() throws Exception {
        String host = System.getenv("DOCKER_HOST");

        if (host != null && !host.isBlank()) {
            assertEquals(URI.create(host), DockerClientFactory.instance().getTransportConfig().getDockerHost());
        }

        DockerClientFactory.instance().client().pingCmd().exec();
        POSTGRES.start();
        // Simulate the existing deployment: postgres owns objects, data and an accidental column grant.
        DatabaseRoles.migrateAll(POSTGRES, ROOT, true);
        DatabaseRoles.provision(POSTGRES, ROOT);

        try (var connection = admin(); var statement = connection.createStatement()) {
            statement.execute("insert into users (id, email, password_hash) values ('" + USER + "', 'roles@test.local', 'fixture')");
            statement.execute("insert into accounts (user_id, currency, balance) values ('" + USER + "', 'USDT', 17)");
            statement.execute("insert into wallet_balances (id, user_id, currency, available) values ('" + WALLET + "', '" + USER + "', 'USDT', 23)");
            statement.execute("alter table accounts owner to tjtrade_user");
            statement.execute("grant update (balance) on accounts to tjtrade_user");
            statement.execute("grant update (locked) on wallet_balances to tjtrade_user");
        }

        DatabaseRoles.provision(POSTGRES, ROOT);
        DatabaseRoles.migrateAll(POSTGRES, ROOT, false);
        DatabaseRoles.applyGrants(POSTGRES, ROOT);
        DatabaseRoles.applyGrants(POSTGRES, ROOT);
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
    }

    @Test
    void adoptionPreservesMoneyAndTransfersOwnershipToMigrationRole() throws Exception {
        try (var connection = admin(); var statement = connection.createStatement()) {
            try (var result = statement.executeQuery("select balance from accounts")) {
                assertTrue(result.next());
                assertEquals(0, result.getBigDecimal(1).compareTo(new java.math.BigDecimal("17")));
            }

            try (var result = statement.executeQuery("select available from wallet_balances")) {
                assertTrue(result.next());
                assertEquals(0, result.getBigDecimal(1).compareTo(new java.math.BigDecimal("23")));
            }

            try (var result = statement.executeQuery("""
                    select count(*) from pg_class c join pg_namespace n on n.oid = c.relnamespace
                    where n.nspname = 'public' and c.relkind in ('r', 'p', 'S', 'v', 'm')
                      and c.relowner <> 'tjtrade_migration'::regrole
                    """)) {
                assertTrue(result.next());
                assertEquals(0, result.getInt(1));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"tjtrade_user", "tjtrade_ledger", "tjtrade_matching"})
    void runtimeRolesCannotEscalateOrChangeSchema(String role) throws Exception {
        try (var connection = DatabaseRoles.connect(POSTGRES, role); var statement = connection.createStatement()) {
            try (var result = statement.executeQuery("""
                    select rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls, rolinherit
                    from pg_roles where rolname = current_user
                    """)) {
                assertTrue(result.next());

                for (int column = 1; column <= 6; column++) {
                    assertFalse(result.getBoolean(column), role);
                }
            }

            for (String sql : List.of("set role tjtrade_migration", "set role " + POSTGRES.getUsername(),
                    "create role forbidden_role", "alter role " + role + " superuser",
                    "create schema forbidden_schema", "create table public.forbidden_table (value int)",
                    "create temporary table forbidden_temp (value int)",
                    "alter table wallet_balances add column forbidden_column int",
                    "alter table wallet_balances owner to " + role,
                    "alter table wallet_balances disable trigger all", "set session_replication_role = replica",
                    "update databasechangelog set description = description where false",
                    "select * from accounts", "truncate accounts")) {
                denied(connection, sql);
            }

            for (String target : DatabaseRoles.RUNTIME) {
                if (!target.equals(role)) {
                    denied(connection, "set role " + target);
                }
            }
        }
    }

    @Test
    void userCannotReadOrModifyAnyFinancialTableOrRestorePrivileges() throws Exception {
        try (var connection = DatabaseRoles.connect(POSTGRES, "tjtrade_user")) {
            for (String table : FINANCE) {
                denied(connection, "select * from " + table);
                denied(connection, "insert into " + table + " default values");
                denied(connection, "delete from " + table + " where false");
                denied(connection, "truncate " + table);
            }

            denied(connection, "update wallet_balances set available = 100000 where false");
            denied(connection, "update wallet_balances set locked = 0 where false");
            denied(connection, "update accounts set balance = 100000 where false");
            denied(connection, "grant update on wallet_balances to tjtrade_user");
            denied(connection, "grant tjtrade_migration to tjtrade_user");
            denied(connection, "select public.wallet_owner_is_active('" + USER + "')");
            denied(connection, "delete from users where false");
        }
    }

    @Test
    void ledgerCannotMutateUsersAndMatchingCannotTouchFinancialState() throws Exception {
        try (var ledger = DatabaseRoles.connect(POSTGRES, "tjtrade_ledger");
             var matching = DatabaseRoles.connect(POSTGRES, "tjtrade_matching")) {
            denied(ledger, "select password_hash from users");
            denied(ledger, "update users set status = 'ACTIVE' where false");
            denied(ledger, "delete from users where false");
            denied(ledger, "update matching_market set last_sequence = 0 where false");
            denied(ledger, "update matching_result_publish_cursor set last_published_sequence = 0 where false");
            denied(matching, "update wallet_balances set available = 100000 where false");
            denied(matching, "select * from users");
            denied(matching, "select * from ledger_matching_inbox");
            denied(matching, "select * from order_cancellation");
            denied(matching, "update order_cancellation set status = 'REJECTED' where false");
            denied(matching, "update ledger_matching_inbox_cursor set last_received_sequence = 0 where false");
            denied(matching, "select public.wallet_owner_is_active('" + USER + "')");

            try (var statement = ledger.createStatement();
                 var result = statement.executeQuery("select public.wallet_owner_is_active('" + USER + "')")) {
                assertTrue(result.next());
                assertTrue(result.getBoolean(1));
            }
        }
    }

    @Test
    void statusFunctionKeepsItsLockAndIgnoresCallerSearchPath() throws Exception {
        try (var ledger = DatabaseRoles.connect(POSTGRES, "tjtrade_ledger");
             var user = DatabaseRoles.connect(POSTGRES, "tjtrade_user");
             var ledgerSql = ledger.createStatement(); var userSql = user.createStatement()) {
            ledger.setAutoCommit(false);
            ledgerSql.execute("set local search_path = pg_catalog");

            try (var result = ledgerSql.executeQuery("select public.wallet_owner_is_active('" + USER + "')")) {
                assertTrue(result.next());
                assertTrue(result.getBoolean(1));
            }

            userSql.execute("set lock_timeout = '300ms'");
            var failure = assertThrows(SQLException.class,
                    () -> userSql.executeUpdate("update users set status = 'SUSPENDED' where id = '" + USER + "'"));
            assertEquals("55P03", failure.getSQLState());
            ledger.rollback();
            user.setAutoCommit(false);
            assertEquals(1, userSql.executeUpdate("update users set status = 'SUSPENDED' where id = '" + USER + "'"));
            user.rollback();
        }
    }

    @Test
    void newMigrationObjectsArePrivateUntilExplicitlyGranted() throws Exception {
        try (var migration = DatabaseRoles.connect(POSTGRES, "tjtrade_migration");
             var statement = migration.createStatement()) {
            statement.execute("create table public.acl_probe (value int)");
            statement.execute("create function public.acl_probe() returns int language sql as 'select 1'");

            try {
                for (String role : DatabaseRoles.RUNTIME) {
                    try (var runtime = DatabaseRoles.connect(POSTGRES, role)) {
                        denied(runtime, "select * from public.acl_probe");
                        denied(runtime, "insert into public.acl_probe values (1)");
                        denied(runtime, "select public.acl_probe()");
                    }
                }
            } finally {
                statement.execute("drop function public.acl_probe()");
                statement.execute("drop table public.acl_probe");
            }
        }
    }

    private static void denied(Connection connection, String sql) throws Exception {
        try (var statement = connection.createStatement()) {
            var failure = assertThrows(SQLException.class, () -> statement.execute(sql), sql);
            assertEquals("42501", failure.getSQLState(), sql + ": " + failure.getMessage());
        }
    }

    private static Connection admin() throws Exception {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }
}
