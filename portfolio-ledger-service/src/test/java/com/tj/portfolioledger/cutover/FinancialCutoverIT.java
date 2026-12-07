package com.tj.portfolioledger.cutover;

import com.tj.portfolioledger.cutover.FinancialCutoverData.*;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.DirectoryResourceAccessor;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class FinancialCutoverIT {

    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(System.getProperty("postgres.image"));
    private static final Path ROOT = Path.of(System.getProperty("project.root"));
    private PGSimpleDataSource source;
    private JdbcTemplate jdbc;
    private String url;
    @TempDir
    Path output;

    @BeforeAll
    static void start() {
        String host = System.getenv("DOCKER_HOST");
        if (host != null && !host.isBlank()) {
            assertEquals(URI.create(host), DockerClientFactory.instance().getTransportConfig().getDockerHost());
        }
        DockerClientFactory.instance().client().pingCmd().exec();
        POSTGRES.start();
    }

    @AfterAll
    static void stop() {
        POSTGRES.stop();
    }

    @BeforeEach
    void migrateFreshSchema() throws Exception {
        source = new PGSimpleDataSource();
        source.setUrl(POSTGRES.getJdbcUrl());
        source.setUser(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());
        String schema = "cutover_" + UUID.randomUUID().toString().replace("-", "");
        new JdbcTemplate(source).execute("create schema " + schema);
        source.setCurrentSchema(schema);
        url = POSTGRES.getJdbcUrl() + (POSTGRES.getJdbcUrl().contains("?") ? "&" : "?") + "currentSchema=" + schema;
        jdbc = new JdbcTemplate(source);

        for (String module : List.of("user-service", "portfolio-ledger-service")) {
            try (var connection = source.getConnection();
                 var resources = new DirectoryResourceAccessor(ROOT.resolve(module).resolve("src/main/resources"))) {
                var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
                try (var migration = new Liquibase("db/changelog/db.changelog-master.xml", resources, database)) {
                    migration.update(new Contexts(), new LabelExpression());
                }
            }
        }
    }

    @Test
    void freshDemoIsConsistentAndSelectsOneCopyOfMoney() throws Exception {
        Path directory = output.resolve("demo");
        FinancialCutoverTool.run(new String[]{"demo", directory.toString()}, environment());
        var snapshot = snapshot();
        assertEquals(4, snapshot.rows().size());
        var files = new FinancialCutoverFiles();
        var plan = new FinancialReconciliation().plan(snapshot, files.decisions(directory.resolve("demo-decisions.csv")));
        BigDecimal totalUsdt = plan.stream().filter(row -> row.key().currency().equals("USDT"))
                .map(row -> new BigDecimal(row.available())).reduce(BigDecimal.ZERO, BigDecimal::add);
        assertEquals(new BigDecimal("1500.00000000"), totalUsdt);
        assertTrue(plan.stream().allMatch(row -> new BigDecimal(row.locked()).signum() == 0));
        assertEquals(4, jdbc.queryForObject("select count(*) from wallet_balance_outbox", Integer.class));
        assertEquals(0, jdbc.queryForObject("select count(*) from fund_reservation", Integer.class));
        assertFalse(Files.readString(directory.resolve("plan/account-wallet-map.csv")).contains("false"));
        assertTrue(Files.readString(directory.resolve("plan/totals.csv")).contains("1500.00000000"));
        assertThrows(IllegalArgumentException.class, () -> FinancialCutoverTool.run(
                new String[]{"demo", output.resolve("repeat").toString()}, environment()));
        assertEquals(4, jdbc.queryForObject("select count(*) from wallet_balances", Integer.class));
        Path artifact = Path.of(System.getProperty("cutover.demo.output", output.resolve("artifact").toString()));
        if (!Files.exists(artifact)) {
            Files.createDirectories(artifact);
            try (var paths = Files.walk(directory)) {
                for (Path path : paths.toList()) {
                    Path target = artifact.resolve(directory.relativize(path));
                    if (Files.isDirectory(path)) {
                        Files.createDirectories(target);
                    } else {
                        Files.copy(path, target);
                    }
                }
            }
        }
    }

    @Test
    void reportRetainsMissingRowsNanAndActiveReservationDetails() throws Exception {
        UUID userId = user();
        jdbc.update("insert into accounts (user_id, currency, balance, reserved_balance) values (?, 'USDT', 'NaN', 99)", userId);
        jdbc.update("insert into wallet_balances (user_id, currency, available, locked) values (?, 'USDT', 10, 5)", userId);
        jdbc.update("insert into accounts (user_id, currency, balance) values (?, 'BTC', 2)", userId);
        reservation(userId, "USDT", "20", "5", "ACTIVE");
        reservation(userId, "USDT", "100", "99", "RELEASED");
        reservation(userId, "ETH", "3", "3", "ACTIVE");
        Path directory = output.resolve("report");
        FinancialCutoverTool.run(new String[]{"report", directory.toString()}, environment());
        String report = Files.readString(directory.resolve("reconciliation.csv"));
        assertTrue(report.contains("NaN"));
        assertTrue(report.contains("LEGACY_ONLY"));
        assertTrue(report.contains("RESERVATIONS_ONLY"));
        assertTrue(report.contains("INVALID_LEGACY_BALANCES_OR_ASSET"));
        assertTrue(report.contains("LEGACY_LOCKED_RESERVATION_MISMATCH"));
        assertTrue(Files.readString(directory.resolve("reservations.csv")).contains("RELEASED"));
        assertEquals("NaN", jdbc.queryForObject("select balance::text from accounts where currency = 'USDT'", String.class));
        assertThrows(IllegalArgumentException.class, () -> FinancialCutoverTool.run(
                new String[]{"plan", directory.resolve("decisions.csv").toString(), output.resolve("plan").toString()}, environment()));
        assertFalse(Files.exists(output.resolve("plan")));
    }

    @Test
    void decisionsAreValidatedAgainstFreshDataAndPlanDoesNotChangeBalances() throws Exception {
        Path directory = output.resolve("demo");
        FinancialCutoverTool.run(new String[]{"demo", directory.toString()}, environment());
        Path planDirectory = output.resolve("verified");
        FinancialCutoverTool.run(new String[]{"plan", directory.resolve("demo-decisions.csv").toString(),
                planDirectory.toString()}, environment());
        assertTrue(Files.exists(planDirectory.resolve("initial-balances.csv")));
        assertEquals(4, jdbc.queryForObject("select count(*) from wallet_balance_outbox", Integer.class));
        jdbc.update("update accounts set balance = balance + 1 where currency = 'USDT'");
        assertThrows(IllegalArgumentException.class, () -> FinancialCutoverTool.run(
                new String[]{"plan", directory.resolve("demo-decisions.csv").toString(), output.resolve("stale").toString()}, environment()));
        assertFalse(Files.exists(output.resolve("stale")));
    }

    @Test
    void reportUsesRepeatableReadAndReadOnlyConnectionAndPreservesQuotedReasons() throws Exception {
        FinancialCutoverTool.run(new String[]{"demo", output.resolve("demo").toString()}, environment());
        try (var connection = source.getConnection()) {
            new FinancialSnapshotReader().read(connection);
            assertTrue(connection.isReadOnly());
            assertEquals(java.sql.Connection.TRANSACTION_REPEATABLE_READ, connection.getTransactionIsolation());
        }
        Path decisions = output.resolve("demo/demo-decisions.csv");
        String reason = "Reviewed, with \"quoted evidence\"\nand a second line";
        String escaped = reason.replace("\"", "\"\"");
        String csv = Files.readString(decisions).replace("Fresh isolated demo; legacy account mirrors the same ledger money.", escaped);
        Files.writeString(decisions, csv);
        var loaded = new FinancialCutoverFiles().decisions(decisions);
        assertEquals(reason, loaded.getFirst().reason());
        var plan = new FinancialReconciliation().plan(snapshot(), loaded);
        assertEquals(reason, plan.getFirst().reason());
    }

    @Test
    void packagedToolRunsWithoutStartingSpringAndRequiresExplicitEndpoint() throws Exception {
        Path jar = ROOT.resolve("portfolio-ledger-service/target/portfolio-ledger-service-0.0.1-SNAPSHOT-exec.jar");
        Path directory = output.resolve("packaged");
        var command = List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Dloader.main=com.tj.portfolioledger.cutover.FinancialCutoverTool",
                "-cp", jar.toString(), "org.springframework.boot.loader.launch.PropertiesLauncher",
                "report", directory.toString());
        var builder = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(output.resolve("tool.log").toFile());
        builder.environment().putAll(environment());
        var process = builder.start();
        assertTrue(process.waitFor(30, java.util.concurrent.TimeUnit.SECONDS));
        assertEquals(0, process.exitValue(), Files.readString(output.resolve("tool.log")));
        assertFalse(Files.readString(output.resolve("tool.log")).contains("Starting PortfolioLedgerServiceApplication"));
        assertTrue(Files.exists(directory.resolve("reconciliation.csv")));
        assertThrows(IllegalArgumentException.class, () -> FinancialCutoverTool.run(
                new String[]{"report", output.resolve("missing").toString()}, Map.of()));
    }

    private Snapshot snapshot() throws Exception {
        try (var connection = source.getConnection()) {
            return new FinancialSnapshotReader().read(connection);
        }
    }

    private Map<String, String> environment() {
        return Map.of("TJTRADE_CUTOVER_URL", url, "TJTRADE_CUTOVER_USER", POSTGRES.getUsername(),
                "TJTRADE_CUTOVER_PASSWORD", POSTGRES.getPassword(), "TJTRADE_DEMO_PASSWORD", "Disposable-demo-test-only");
    }

    private UUID user() {
        UUID userId = UUID.randomUUID();
        jdbc.update("insert into users (id, email, password_hash) values (?, ?, 'fixture')", userId, userId + "@cutover.test");
        return userId;
    }

    private void reservation(UUID userId, String asset, String amount, String remaining, String status) {
        jdbc.update("""
                insert into fund_reservation (order_id, user_id, asset, amount, remaining_amount, status)
                values (?, ?, ?, ?, ?, ?)
                """, UUID.randomUUID(), userId, asset, new BigDecimal(amount), new BigDecimal(remaining), status);
    }
}
