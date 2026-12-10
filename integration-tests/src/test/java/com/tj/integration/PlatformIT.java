package com.tj.integration;

import com.tj.common.event.OrderPlacedEvent;
import com.tj.common.enums.OrderSide;
import com.tj.common.enums.OrderType;
import com.tj.common.grpc.CheckUserRequest;
import com.tj.common.grpc.LockFundsRequest;
import com.tj.common.grpc.PortfolioServiceGrpc;
import com.tj.common.grpc.UserServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.NettyChannelBuilder;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.DirectoryResourceAccessor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class PlatformIT {
    private static final Path ROOT = Path.of(System.getProperty("project.root"));
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(System.getProperty("postgres.image"));
    private static final GenericContainer<?> REDIS = new GenericContainer<>(System.getProperty("redis.image")).withExposedPorts(6379);
    private static final KafkaContainer KAFKA = new KafkaContainer(System.getProperty("kafka.image"))
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");
    private static final Map<String, Process> APPS = new HashMap<>();
    private static final Map<String, Integer> PORTS = new HashMap<>();
    private static int userGrpc;
    private static int ledgerGrpc;

    @BeforeAll
    static void startPlatform() throws Exception {
        String configuredHost = System.getenv("DOCKER_HOST");
        if (configuredHost != null && !configuredHost.isBlank()) {
            assertEquals(URI.create(configuredHost), DockerClientFactory.instance().getTransportConfig().getDockerHost(),
                    "Configured DOCKER_HOST is unavailable; refusing to use another Docker engine");
        }
        DockerClientFactory.instance().client().pingCmd().exec();
        try {
            POSTGRES.start();
            REDIS.start();
            KAFKA.start();
            DatabaseRoles.provision(POSTGRES, ROOT);
            migrate("user-service");
            migrate("portfolio-ledger-service");
            migrate("matching-engine-service");
            DatabaseRoles.applyGrants(POSTGRES, ROOT);
            userGrpc = freePort();
            ledgerGrpc = freePort();
            for (String module : List.of("user-service", "portfolio-ledger-service", "order-risk-service",
                    "matching-engine-service", "market-data-service", "api-gateway")) {
                startApp(module);
            }
        } catch (Exception | AssertionError failure) {
            stopPlatform();
            throw failure;
        }
    }

    private static void migrate(String module) throws Exception {
        try (var connection = DatabaseRoles.connect(POSTGRES, "tjtrade_migration");
             var resources = new DirectoryResourceAccessor(ROOT.resolve(module).resolve("src/main/resources"))) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));
            try (var migration = new Liquibase("db/changelog/db.changelog-master.xml", resources, database)) {
                migration.update(new Contexts(), new LabelExpression());
                migration.validate();
            }
        }
    }

    private static int freePort() throws Exception {
        try (var socket = new ServerSocket(0)) { return socket.getLocalPort(); }
    }

    private static void startApp(String module) throws Exception {
        int port = freePort();
        PORTS.put(module, port);
        Path log = ROOT.resolve("integration-tests/target/startup-logs/" + module + ".log");
        Files.createDirectories(log.getParent());
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-Xmx256m", "-jar", ROOT.resolve(module + "/target/" + module + "-" + System.getProperty("project.version") + "-exec.jar").toString(),
                "--server.port=" + port,
                "--spring.data.redis.host=" + REDIS.getHost(), "--spring.data.redis.port=" + REDIS.getMappedPort(6379),
                "--spring.kafka.bootstrap-servers=" + KAFKA.getBootstrapServers(),
                "--tjtrade.grpc.deadline=10s", "--spring.kafka.consumer.auto-offset-reset=earliest", "--spring.liquibase.enabled=false"));
        if (module.equals("user-service") || module.equals("portfolio-ledger-service")) {
            command.add("--spring.grpc.server.port=" + (module.equals("user-service") ? userGrpc : ledgerGrpc));
            command.add("--spring.profiles.active=tls");
        }
        if (module.equals("portfolio-ledger-service")) {
            command.add("--spring.grpc.client.channel.user-service.target=static://localhost:" + userGrpc);
            command.add("--tjtrade.wallet.simulator-enabled=true");
            command.add("--tjtrade.cancellation.enabled=true");
        }
        if (module.equals("order-risk-service")) {
            command.add("--spring.profiles.active=tls");
            command.add("--spring.grpc.client.channel.user-service.target=static://localhost:" + userGrpc);
            command.add("--spring.grpc.client.channel.portfolio-ledger-service.target=static://localhost:" + ledgerGrpc);
        }
        if (module.equals("matching-engine-service")) {
            // Windows process termination does not send LeaveGroup. Bound failure detection
            // for this test instead of assuming the consumer rejoins immediately after HTTP startup.
            command.add("--spring.kafka.consumer.properties.session.timeout.ms=10000");
            command.add("--spring.kafka.consumer.properties.heartbeat.interval.ms=3000");
        }
        var builder = new ProcessBuilder(command).directory(ROOT.toFile()).redirectErrorStream(true).redirectOutput(log.toFile());
        String databasePrefix = switch (module) {
            case "user-service" -> "USER";
            case "portfolio-ledger-service" -> "LEDGER";
            case "matching-engine-service" -> "MATCHING";
            default -> null;
        };

        // Keep host datasource overrides and deployment secrets out of the application processes.
        for (String key : List.copyOf(builder.environment().keySet())) {
            if (key.startsWith("SPRING_DATASOURCE_") || key.startsWith("TJTRADE_MIGRATION_")
                    || key.startsWith("POSTGRES_") || key.startsWith("USER_DB_")
                    || key.startsWith("LEDGER_DB_") || key.startsWith("MATCHING_DB_")) {
                builder.environment().remove(key);
            }
        }

        if (databasePrefix != null) {
            builder.environment().put(databasePrefix + "_DB_URL", POSTGRES.getJdbcUrl());
            builder.environment().put(databasePrefix + "_DB_PASSWORD", DatabaseRoles.PASSWORD);
            builder.environment().remove(databasePrefix + "_DB_USER");
        }

        builder.environment().put("USER_HTTP_URI", "http://localhost:" + PORTS.get("user-service"));
        builder.environment().put("RISK_HTTP_URI", "http://localhost:" + PORTS.get("order-risk-service"));
        builder.environment().put("LEDGER_HTTP_URI", "http://localhost:" + PORTS.get("portfolio-ledger-service"));
        builder.environment().put("JWTSECRET", java.util.Base64.getEncoder().encodeToString(
                "platform-smoke-test-secret-at-least-32-bytes-long".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        builder.environment().put("GRPC_TLS_CERT", ROOT.resolve("integration-tests/src/test/resources/tls/server.crt").toString());
        builder.environment().put("GRPC_TLS_KEY", ROOT.resolve("integration-tests/src/test/resources/tls/server.key").toString());
        builder.environment().put("GRPC_TLS_CA", ROOT.resolve("integration-tests/src/test/resources/tls/server.crt").toString());
        Process process = builder.start();
        APPS.put(module, process);
        Instant limit = Instant.now().plusSeconds(90);
        while (Instant.now().isBefore(limit)) {
            if (!process.isAlive()) { fail(module + " exited. Startup log:\n" + Files.readString(log)); }
            if (Files.readString(log).contains("Started ")) { return; }
            Thread.sleep(250);
        }
        fail(module + " did not start. Startup log:\n" + Files.readString(log));
    }

    @AfterAll
    static void stopPlatform() {
        APPS.values().forEach(process -> {
            process.destroy();
            try { if (!process.waitFor(10, TimeUnit.SECONDS)) { process.destroyForcibly().waitFor(); } }
            catch (InterruptedException exception) { Thread.currentThread().interrupt(); process.destroyForcibly(); }
        });
        APPS.clear();
        KAFKA.stop();
        REDIS.stop();
        POSTGRES.stop();
    }

    @Test
    void allSixPackagedApplicationsServeHttp() throws Exception {
        var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        for (var app : APPS.entrySet()) {
            assertTrue(app.getValue().isAlive(), app.getKey());
            var request = HttpRequest.newBuilder(URI.create("http://localhost:" + PORTS.get(app.getKey()) + "/__platform_probe__"))
                    .timeout(Duration.ofSeconds(10)).build();
            assertEquals(404, client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode(), app.getKey());
        }
    }

    @Test
    void databasePoolsUseIsolatedRuntimeLogins() throws Exception {
        try (var connection = databaseConnection(); var statement = connection.createStatement();
             var result = statement.executeQuery("""
                     select distinct usename from pg_stat_activity
                     where datname = current_database() and pid <> pg_backend_pid() and backend_type = 'client backend'
                     """)) {
            var logins = new java.util.HashSet<String>();

            while (result.next()) {
                logins.add(result.getString(1));
            }

            assertEquals(new java.util.HashSet<>(DatabaseRoles.RUNTIME), logins,
                    "Packaged applications must use runtime logins, never administrator or migration credentials");
        }
    }

    private ManagedChannel tlsChannel(int port) throws Exception {
        return NettyChannelBuilder.forAddress("localhost", port)
                .sslContext(GrpcSslContexts.forClient().trustManager(ROOT.resolve("integration-tests/src/test/resources/tls/server.crt").toFile()).build()).build();
    }

    @Test
    void generatedGrpcStubsCallBothServicesOverTls() throws Exception {
        ManagedChannel user = tlsChannel(userGrpc);
        ManagedChannel ledger = tlsChannel(ledgerGrpc);
        UUID ledgerUserId = createFundedWallet("1000");
        try {
            assertFalse(UserServiceGrpc.newBlockingStub(user).withDeadlineAfter(5, TimeUnit.SECONDS)
                    .checkUserExists(CheckUserRequest.newBuilder().setUserId(UUID.randomUUID().toString()).build()).getExists());
            assertTrue(PortfolioServiceGrpc.newBlockingStub(ledger).withDeadlineAfter(5, TimeUnit.SECONDS)
                    .lockFunds(LockFundsRequest.newBuilder().setUserId(ledgerUserId.toString()).setAsset("USDT")
                            .setAmount("1.00").setOrderId(UUID.randomUUID().toString()).build()).getSuccess());
        } finally { user.shutdownNow().awaitTermination(5, TimeUnit.SECONDS); ledger.shutdownNow().awaitTermination(5, TimeUnit.SECONDS); }
    }


    @Test
    void migrationsAreRepeatableAndCreatePostgresTypes() throws Exception {
        int appliedBeforeReplay;
        try (var connection = databaseConnection(); var statement = connection.createStatement();
             var result = statement.executeQuery("select count(*) from databasechangelog")) {
            assertTrue(result.next());
            appliedBeforeReplay = result.getInt(1);
            assertTrue(appliedBeforeReplay > 0);
        }
        migrate("user-service");
        migrate("portfolio-ledger-service");
        migrate("matching-engine-service");
        try (var connection = DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             var statement = connection.createStatement()) {
            try (var result = statement.executeQuery("select count(*) from databasechangelog")) { assertTrue(result.next()); assertEquals(appliedBeforeReplay, result.getInt(1), "Replaying migrations must not add changesets"); }
            try (var result = statement.executeQuery("select data_type from information_schema.columns where table_name='users' and column_name='id'")) { assertTrue(result.next()); assertEquals("uuid", result.getString(1)); }
            try (var result = statement.executeQuery("select data_type from information_schema.columns where table_name='users' and column_name='created_at'")) { assertTrue(result.next()); assertEquals("timestamp with time zone", result.getString(1)); }
        }
    }

    @Test
    void generatedSchemaMatchesMigratedPostgres() throws Exception {
        Map<String, org.jooq.Table<?>> tables = new HashMap<>();
        for (Class<?> contracts : List.of(com.tj.user.jooq.Tables.class, com.tj.portfolioledger.jooq.Tables.class)) {
            for (var reference : contracts.getFields()) {
                var table = (org.jooq.Table<?>) reference.get(null);
                tables.put(table.getName(), table);
            }
        }
        try (var connection = DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())) {
            var actualTables = new java.util.HashSet<String>();
            try (var metadata = connection.getMetaData().getTables(null, "public", "%", new String[]{"TABLE"})) {
                while (metadata.next()) {
                    String name = metadata.getString("TABLE_NAME");
                    if (!name.startsWith("databasechangelog") && !name.startsWith("matching_")) { actualTables.add(name); }
                }
            }
            assertTrue(actualTables.remove("accounts"), "Archived accounts must remain available for reconciliation");
            assertFalse(tables.containsKey("accounts"), "Runtime jOOQ models must exclude archived accounts");
            assertEquals(tables.keySet(), actualTables, "Codegen inputs must cover active application tables");
            for (var table : tables.values()) {
                var columns = new java.util.HashSet<String>();
                try (var metadata = connection.getMetaData().getColumns(null, "public", table.getName(), "%")) {
                    while (metadata.next()) {
                        String name = metadata.getString("COLUMN_NAME");
                        columns.add(name);
                        var field = table.field(name);
                        assertNotNull(field, table.getName() + "." + name);
                        Class<?> expected = switch (metadata.getString("TYPE_NAME")) {
                            case "uuid" -> UUID.class;
                            case "timestamptz" -> java.time.OffsetDateTime.class;
                            case "numeric" -> BigDecimal.class;
                            case "varchar" -> String.class;
                            case "int8" -> Long.class;
                            case "int4" -> Integer.class;
                            case "jsonb" -> org.jooq.JSONB.class;
                            default -> throw new AssertionError("Add an explicit type assertion for " + name);
                        };
                        assertEquals(expected, field.getType(), table.getName() + "." + name);
                        assertEquals(metadata.getInt("NULLABLE") == java.sql.DatabaseMetaData.columnNullable,
                                field.getDataType().nullable(), table.getName() + "." + name);
                        if (expected == BigDecimal.class) {
                            assertEquals(metadata.getInt("COLUMN_SIZE"), field.getDataType().precision());
                            assertEquals(metadata.getInt("DECIMAL_DIGITS"), field.getDataType().scale());
                        }
                    }
                }
                assertEquals(java.util.Arrays.stream(table.fields()).map(org.jooq.Field::getName)
                        .collect(java.util.stream.Collectors.toSet()), columns);
            }
        }
    }

    @Test
    void tlsRejectsUntrustedCertificate() throws Exception {
        var channel = NettyChannelBuilder.forAddress("localhost", userGrpc).useTransportSecurity().build();
        try {
            var failure = assertThrows(io.grpc.StatusRuntimeException.class, () -> UserServiceGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(5, TimeUnit.SECONDS).checkUserExists(CheckUserRequest.newBuilder()
                            .setUserId(UUID.randomUUID().toString()).build()));
            assertEquals(io.grpc.Status.Code.UNAVAILABLE, failure.getStatus().getCode());
        } finally { channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS); }
    }

    @Test
    void jacksonThreeKafkaRoundTripPreservesDecimalUuidAndInstant() throws Exception {
        String topic = "platform-round-trip-" + UUID.randomUUID();
        var event = new OrderPlacedEvent(UUID.randomUUID(), UUID.randomUUID(), "BTC-USDT", OrderSide.BUY, OrderType.LIMIT,
                new BigDecimal("12345.12345678"), new BigDecimal("0.12345678"), Instant.parse("2026-01-01T00:00:00.123456Z"));
        Map<String, Object> producerProperties = Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        Map<String, Object> consumerProperties = Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "platform-" + UUID.randomUUID(), ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        var deserializer = new JacksonJsonDeserializer<>(OrderPlacedEvent.class);
        deserializer.addTrustedPackages("com.tj.common.event");
        try (var producer = new KafkaProducer<String, OrderPlacedEvent>(producerProperties, new StringSerializer(), new JacksonJsonSerializer<>());
             var consumer = new KafkaConsumer<String, OrderPlacedEvent>(consumerProperties, new StringDeserializer(), deserializer)) {
            producer.send(new ProducerRecord<>(topic, event.orderId().toString(), event)).get(15, TimeUnit.SECONDS);
            consumer.subscribe(List.of(topic));
            Instant limit = Instant.now().plusSeconds(30);
            while (Instant.now().isBefore(limit)) {
                var records = consumer.poll(Duration.ofSeconds(1));
                if (!records.isEmpty()) { assertEquals(event, records.iterator().next().value()); return; }
            }
            fail("Kafka did not return the serialized event");
        }
    }

    @Test
    void httpAdmissionReachesDurableMatchingAndRetrySurvivesMatchingRestart() throws Exception {
        UUID buyer = createFundedWallet("1000");
        UUID firstOrder = UUID.randomUUID();
        String firstBody = orderCommand(firstOrder, buyer, "BUY", "2");

        var response = submitOrder(firstBody);
        assertEquals(200, response.statusCode(), response.body());
        assertTrue(response.body().contains(firstOrder.toString()));
        awaitMatching(firstOrder);

        Process old = APPS.get("matching-engine-service");
        old.destroy();
        assertTrue(old.waitFor(10, TimeUnit.SECONDS));
        startApp("matching-engine-service");

        var retry = submitOrder(firstBody);
        assertEquals(200, retry.statusCode(), retry.body());
        assertTrue(retry.body().contains("ALREADY_ACCEPTED"));

        UUID seller = createUser();
        try (var connection = databaseConnection(); var statement = connection.prepareStatement(
                "insert into wallet_balances (user_id, currency, available, locked) values (?, 'BTC', 1, 0)")) {
            statement.setObject(1, seller);
            assertEquals(1, statement.executeUpdate());
        }

        UUID secondOrder = UUID.randomUUID();
        var sell = submitOrder(orderCommand(secondOrder, seller, "SELL", "1"));
        assertEquals(200, sell.statusCode(), sell.body());
        awaitMatching(secondOrder);
        assertPublishedMatchingResults(List.of(firstOrder, secondOrder));

        try (var connection = databaseConnection()) {
            try (var statement = connection.prepareStatement("select count(*) from fund_reservation where order_id in (?, ?)")) {
                statement.setObject(1, firstOrder);
                statement.setObject(2, secondOrder);
                try (var rows = statement.executeQuery()) { assertTrue(rows.next()); assertEquals(2, rows.getInt(1)); }
            }

            try (var statement = connection.prepareStatement("select remaining_quantity from matching_order where order_id = ?")) {
                statement.setObject(1, firstOrder);
                try (var rows = statement.executeQuery()) { assertTrue(rows.next()); assertEquals(0, BigDecimal.ONE.compareTo(rows.getBigDecimal(1))); }
            }

            try (var statement = connection.prepareStatement("select payload->'fills'->0->>'buyOrderId', payload->'fills'->0->>'sellOrderId' from matching_result_outbox where payload->>'orderId' = ?")) {
                statement.setString(1, secondOrder.toString());
                try (var rows = statement.executeQuery()) {
                    assertTrue(rows.next());
                    assertEquals(firstOrder.toString(), rows.getString(1));
                    assertEquals(secondOrder.toString(), rows.getString(2));
                }
            }

            try (var statement = connection.prepareStatement("select available, locked from wallet_balances where user_id = ? and currency = 'USDT'")) {
                statement.setObject(1, buyer);
                try (var rows = statement.executeQuery()) {
                    assertTrue(rows.next());
                    assertEquals(0, new BigDecimal("800").compareTo(rows.getBigDecimal(1)));
                    assertEquals(0, new BigDecimal("100").compareTo(rows.getBigDecimal(2)));
                }
            }
        }

        var conflict = submitOrder(firstBody.replace("\"quantity\":\"2\"", "\"quantity\":\"3\""));
        assertEquals(409, conflict.statusCode(), conflict.body());
    }

    private static void assertPublishedMatchingResults(List<UUID> orderIds) throws Exception {
        Instant deadline = Instant.now().plusSeconds(20);

        while (Instant.now().isBefore(deadline)) {
            try (var connection = databaseConnection(); var statement = connection.prepareStatement(
                    "select count(*) from matching_result_outbox where payload->>'orderId' in (?, ?) and published_at is not null")) {
                statement.setString(1, orderIds.get(0).toString());
                statement.setString(2, orderIds.get(1).toString());

                try (var rows = statement.executeQuery()) {
                    assertTrue(rows.next());

                    if (rows.getInt(1) == orderIds.size()) {
                        break;
                    }
                }
            }

            Thread.sleep(100);
        }

        Map<String, Object> properties = Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false, ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed",
                ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 10000);
        var codec = new com.tj.messaging.MatchingResultMessageCodec();
        var seen = new HashMap<UUID, String>();

        try (var consumer = new KafkaConsumer<>(properties, new StringDeserializer(), new StringDeserializer())) {
            consumer.assign(List.of(new org.apache.kafka.common.TopicPartition(com.tj.common.event.MatchingResults.RESULTS, 0),
                    new org.apache.kafka.common.TopicPartition(com.tj.common.event.MatchingResults.RESULTS, 1),
                    new org.apache.kafka.common.TopicPartition(com.tj.common.event.MatchingResults.RESULTS, 2)));
            consumer.seekToBeginning(consumer.assignment());
            deadline = Instant.now().plusSeconds(15);

            while (Instant.now().isBefore(deadline) && seen.size() < orderIds.size()) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    var message = codec.decode(record.key(), record.value());

                    if (orderIds.contains(message.payload().orderId())) {
                        String previous = seen.putIfAbsent(message.payload().orderId(), record.value());

                        if (previous != null) {
                            assertEquals(previous, record.value(), "Result retry must preserve its persisted envelope");
                        }
                    }
                }
            }
        }

        assertEquals(new java.util.HashSet<>(orderIds), seen.keySet());

        try (var connection = databaseConnection(); var statement = connection.prepareStatement(
                "select event_id, payload::text, created_at, published_at from matching_result_outbox where payload->>'orderId' = ?")) {
            for (UUID orderId : orderIds) {
                statement.setString(1, orderId.toString());

                try (var rows = statement.executeQuery()) {
                    assertTrue(rows.next());
                    var message = codec.decode(seen.get(orderId));
                    assertEquals(rows.getObject("event_id", UUID.class), message.eventId());
                    assertEquals(rows.getObject("created_at", java.time.OffsetDateTime.class).toInstant(), message.occurredAt());
                    assertNotNull(rows.getObject("published_at"));
                    assertEquals(codec.encodeBatch(message.payload()), codec.encodeBatch(codec.decodeBatch(rows.getString("payload"))));
                }
            }
        }

        assertAppliedMatchingResults(orderIds, seen);
    }

    private static void assertAppliedMatchingResults(List<UUID> orderIds, Map<UUID, String> events) throws Exception {
        String consumer = "ledger-matching-results-v1";
        Instant deadline = Instant.now().plusSeconds(20);
        Map<UUID, Instant> receivedAt = new HashMap<>();
        var codec = new com.tj.messaging.MatchingResultMessageCodec();

        while (Instant.now().isBefore(deadline)) {
            receivedAt.clear();

            try (var connection = databaseConnection(); var statement = connection.prepareStatement(
                    "select order_id, event_id, payload::text, payload_hash, status, received_at, applied_at from ledger_matching_inbox where consumer = ? and order_id in (?, ?) and status = 'APPLIED'")) {
                statement.setString(1, consumer);
                statement.setObject(2, orderIds.get(0));
                statement.setObject(3, orderIds.get(1));

                try (var rows = statement.executeQuery()) {
                    while (rows.next()) {
                        UUID orderId = rows.getObject("order_id", UUID.class);
                        var event = codec.decode(events.get(orderId));
                        assertEquals(event.eventId(), rows.getObject("event_id", UUID.class));
                        assertEquals(codec.canonicalize(events.get(orderId)), codec.canonicalize(rows.getString("payload")));
                        assertEquals(codec.payloadHash(events.get(orderId)), rows.getString("payload_hash"));
                        assertEquals("APPLIED", rows.getString("status"));
                        assertNotNull(rows.getObject("applied_at"));
                        receivedAt.put(orderId, rows.getObject("received_at", java.time.OffsetDateTime.class).toInstant());
                    }
                }
            }

            if (receivedAt.size() == orderIds.size()) {
                break;
            }

            Thread.sleep(100);
        }

        assertEquals(new java.util.HashSet<>(orderIds), receivedAt.keySet());
        var properties = new HashMap<String, Object>();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        properties.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "platform-inbox-replay-" + UUID.randomUUID());
        properties.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 15000L);
        org.apache.kafka.clients.producer.RecordMetadata replay;

        try (var producer = new KafkaProducer<String, String>(properties, new StringSerializer(), new StringSerializer())) {
            producer.initTransactions();
            producer.beginTransaction();
            replay = producer.send(new ProducerRecord<>(com.tj.common.event.MatchingResults.RESULTS,
                    "BTC_USDT", events.get(orderIds.getFirst()))).get(5, TimeUnit.SECONDS);
            producer.commitTransaction();
        }

        boolean committed = false;
        deadline = Instant.now().plusSeconds(20);

        try (var admin = org.apache.kafka.clients.admin.AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            while (Instant.now().isBefore(deadline)) {
                var offsets = admin.listConsumerGroupOffsets(consumer).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                var offset = offsets.get(new org.apache.kafka.common.TopicPartition(replay.topic(), replay.partition()));

                if (offset != null && offset.offset() > replay.offset()) {
                    committed = true;
                    break;
                }

                Thread.sleep(100);
            }
        }

        assertTrue(committed, "Ledger must acknowledge a duplicate after verifying its durable receipt");

        try (var connection = databaseConnection(); var statement = connection.prepareStatement(
                "select t.quantity, t.price, b.filled_quantity, b.status, s.status, rb.remaining_amount, rs.remaining_amount "
                        + "from trades t join orders b on b.id = t.buy_order_id join orders s on s.id = t.sell_order_id "
                        + "join fund_reservation rb on rb.order_id = b.id join fund_reservation rs on rs.order_id = s.id "
                        + "where b.id = ? and s.id = ?")) {
            statement.setObject(1, orderIds.get(0));
            statement.setObject(2, orderIds.get(1));

            try (var rows = statement.executeQuery()) {
                assertTrue(rows.next());
                assertEquals(0, BigDecimal.ONE.compareTo(rows.getBigDecimal(1)));
                assertEquals(0, new BigDecimal("100").compareTo(rows.getBigDecimal(2)));
                assertEquals(0, BigDecimal.ONE.compareTo(rows.getBigDecimal(3)));
                assertEquals("PARTIALLY_FILLED", rows.getString(4));
                assertEquals("FILLED", rows.getString(5));
                assertEquals(0, new BigDecimal("100").compareTo(rows.getBigDecimal(6)));
                assertEquals(0, BigDecimal.ZERO.compareTo(rows.getBigDecimal(7)));
                assertFalse(rows.next(), "A replay must not insert a second trade");
            }
        }

        try (var connection = databaseConnection(); var statement = connection.prepareStatement(
                "select count(*), min(received_at), max(received_at) from ledger_matching_inbox where consumer = ? and order_id = ?")) {
            for (UUID orderId : orderIds) {
                statement.setString(1, consumer);
                statement.setObject(2, orderId);

                try (var rows = statement.executeQuery()) {
                    assertTrue(rows.next());
                    assertEquals(1, rows.getInt(1));
                    assertEquals(receivedAt.get(orderId), rows.getObject(2, java.time.OffsetDateTime.class).toInstant());
                    assertEquals(receivedAt.get(orderId), rows.getObject(3, java.time.OffsetDateTime.class).toInstant());
                }
            }
        }
    }

    @Test
    void httpAdmissionRejectsMissingStableIdAndInsufficientFundsWithoutCreatingOrder() throws Exception {
        UUID userId = createFundedWallet("1");
        UUID orderId = UUID.randomUUID();
        String body = orderCommand(orderId, userId, "BUY", "1");
        var insufficient = submitOrder(body);
        assertEquals(400, insufficient.statusCode(), insufficient.body());
        var missing = submitOrder(body.replace("\"orderId\":\"" + orderId + "\",", ""));
        assertEquals(400, missing.statusCode(), missing.body());

        try (var connection = databaseConnection(); var statement = connection.prepareStatement("select count(*) from orders where id = ?")) {
            statement.setObject(1, orderId);
            try (var rows = statement.executeQuery()) { assertTrue(rows.next()); assertEquals(0, rows.getInt(1)); }
        }
    }

    private static String orderCommand(UUID orderId, UUID userId, String side, String quantity) {
        return "{\"orderId\":\"" + orderId + "\",\"userId\":\"" + userId
                + "\",\"symbol\":\"BTC_USDT\",\"side\":\"" + side
                + "\",\"type\":\"LIMIT\",\"price\":\"100\",\"quantity\":\"" + quantity + "\"}";
    }

    private static HttpResponse<String> submitOrder(String body) throws Exception {
        var mapper = tools.jackson.databind.json.JsonMapper.builder().build();
        String userId = mapper.readTree(body).get("userId").asString();
        return riskHttp("order-risk-service", walletToken(userId, Instant.now().plusSeconds(300)), body);
    }

    private static HttpResponse<String> riskHttp(String module, String token, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + PORTS.get(module) + "/api/v1/risk"));
        if (token != null) {
            request.header("Authorization", "Bearer " + token);
        }

        return HttpClient.newHttpClient().send(request
                .header("Content-Type", "application/json")
                .timeout(Duration.ofSeconds(15))
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void awaitMatching(UUID orderId) throws Exception {
        Instant limit = Instant.now().plusSeconds(30);

        try (var connection = databaseConnection(); var statement = connection.prepareStatement("select count(*) from matching_inbox where order_id = ?")) {
            statement.setObject(1, orderId);

            while (Instant.now().isBefore(limit)) {
                try (var rows = statement.executeQuery()) {
                    assertTrue(rows.next());
                    if (rows.getInt(1) == 1) { return; }
                }
                Thread.sleep(100);
            }
        }

        fail("Accepted order did not reach durable matching: " + orderId);
    }

    @Test
    void walletHttpApiUsesJwtOwnerAndPreservesBalancesOnRetry() throws Exception {
        UUID owner = createUser();
        UUID other = createUser();
        String token = walletToken(owner.toString(), Instant.now().plusSeconds(300));
        var mapper = tools.jackson.databind.json.JsonMapper.builder().build();
        var created = walletHttp("api-gateway", "POST", "", token, "{\"currency\":\"USDT\"}");
        assertEquals(201, created.statusCode(), created.body());
        var first = mapper.readTree(created.body());
        String walletId = first.get("walletId").asString();
        assertEquals(owner.toString(), first.get("userId").asString());
        assertEquals("0.00000000", first.get("total").asString());
        assertEquals("/api/v1/wallets/" + walletId, created.headers().firstValue("Location").orElseThrow());

        try (var connection = databaseConnection();
             var statement = connection.prepareStatement("update wallet_balances set available = 12.34567890, locked = 2 where id = ?")) {
            statement.setObject(1, UUID.fromString(walletId));
            assertEquals(1, statement.executeUpdate());
        }

        var repeated = walletHttp("portfolio-ledger-service", "POST", "", token, "{\"currency\":\"USDT\"}");
        assertEquals(200, repeated.statusCode(), repeated.body());
        var current = mapper.readTree(repeated.body());
        assertEquals(walletId, current.get("walletId").asString());
        assertEquals("12.34567890", current.get("available").asString());
        assertEquals("2.00000000", current.get("locked").asString());
        assertEquals("14.34567890", current.get("total").asString());
        assertEquals(200, walletHttp("api-gateway", "GET", "/" + walletId, token, null).statusCode());
        var ownList = walletHttp("portfolio-ledger-service", "GET", "", token, null);
        assertEquals(200, ownList.statusCode());
        assertEquals(1, mapper.readTree(ownList.body()).size());
        String otherToken = walletToken(other.toString(), Instant.now().plusSeconds(300));
        var forbidden = walletHttp("portfolio-ledger-service", "GET", "/" + walletId, otherToken, null);
        assertEquals(404, forbidden.statusCode());
        assertTrue(forbidden.headers().firstValue("Content-Type").orElseThrow().startsWith("application/problem+json"));
        assertEquals(0, mapper.readTree(walletHttp("portfolio-ledger-service", "GET", "", otherToken, null).body()).size());
    }

    @Test
    void walletHttpApiRejectsUntrustedIdentityAndInvalidFundingFields() throws Exception {
        UUID userId = createUser();
        String token = walletToken(userId.toString(), Instant.now().plusSeconds(300));

        for (String invalid : new String[]{null, "bad-token", walletToken(userId.toString(), Instant.now().minusSeconds(300)), walletToken("not-a-uuid", Instant.now().plusSeconds(300))}) {
            for (String module : List.of("portfolio-ledger-service", "api-gateway")) {
                var response = walletHttp(module, "POST", "", invalid, "{\"currency\":\"BTC\"}");
                assertEquals(401, response.statusCode(), response.body());
                assertTrue(response.headers().firstValue("Content-Type").orElseThrow().startsWith("application/problem+json"));
            }
        }

        for (String body : new String[]{"{}", "{\"currency\":\"USD\"}", "{\"currency\":\"BTC\",\"available\":100}", "{\"currency\":\"BTC\",\"userId\":\"" + UUID.randomUUID() + "\"}"}) {
            assertEquals(400, walletHttp("portfolio-ledger-service", "POST", "", token, body).statusCode());
        }

        var forgedHeader = HttpRequest.newBuilder(URI.create("http://localhost:" + PORTS.get("portfolio-ledger-service") + "/api/v1/wallets"))
                .header("X-User-Id", userId.toString()).GET().build();
        assertEquals(401, HttpClient.newHttpClient().send(forgedHeader, HttpResponse.BodyHandlers.ofString()).statusCode());
        assertEquals(404, walletHttp("portfolio-ledger-service", "POST", "", walletToken(UUID.randomUUID().toString(), Instant.now().plusSeconds(300)), "{\"currency\":\"BTC\"}").statusCode());

        try (var connection = databaseConnection();
             var statement = connection.prepareStatement("update users set status = 'DELETED' where id = ?")) {
            statement.setObject(1, userId);
            assertEquals(1, statement.executeUpdate());
        }

        assertEquals(403, walletHttp("portfolio-ledger-service", "POST", "", token, "{\"currency\":\"BTC\"}").statusCode());
        try (var connection = databaseConnection();
             var statement = connection.prepareStatement("select count(*) from wallet_balances where user_id = ?")) {
            statement.setObject(1, userId);
            try (var rows = statement.executeQuery()) { assertTrue(rows.next()); assertEquals(0, rows.getInt(1)); }
        }
    }

    @Test
    void simulatedFundingIsAuthenticatedIdempotentAndSurvivesLedgerRestart() throws Exception {
        UUID userId = createUser();
        String token = walletToken(userId.toString(), Instant.now().plusSeconds(600));
        var mapper = tools.jackson.databind.json.JsonMapper.builder().build();
        var created = walletHttp("api-gateway", "POST", "", token, "{\"currency\":\"USDT\"}");
        assertEquals(201, created.statusCode(), created.body());
        String walletId = mapper.readTree(created.body()).get("walletId").asString();
        UUID operationId = UUID.randomUUID();
        String body = "{\"operationId\":\"" + operationId + "\",\"amount\":\"12.34567890\"}";
        String suffix = "/" + walletId + "/simulated-deposits";
        var first = walletHttp("api-gateway", "POST", suffix, token, body);
        assertEquals(200, first.statusCode(), first.body());
        assertEquals("APPLIED", mapper.readTree(first.body()).get("outcome").asString());
        assertEquals("12.34567890", mapper.readTree(first.body()).get("wallet").get("available").asString());
        assertEquals(409, walletHttp("portfolio-ledger-service", "POST", suffix, token, body.replace("12.34567890", "13")).statusCode());
        assertEquals(401, walletHttp("portfolio-ledger-service", "POST", suffix, null, body).statusCode());
        String otherToken = walletToken(createUser().toString(), Instant.now().plusSeconds(300));
        assertEquals(404, walletHttp("api-gateway", "POST", suffix, otherToken, body).statusCode());

        for (String invalid : List.of("{}", body.replace("12.34567890", "0"), body.replace("12.34567890", "0.000000001"),
                body.substring(0, body.length() - 1) + ",\"initiatorId\":\"" + userId + "\"}")) {
            assertEquals(400, walletHttp("portfolio-ledger-service", "POST", suffix, token, invalid).statusCode());
        }

        UUID withdrawId = UUID.randomUUID();
        String withdrawal = "{\"operationId\":\"" + withdrawId + "\",\"amount\":\"2\"}";
        var debit = walletHttp("api-gateway", "POST", "/" + walletId + "/simulated-withdrawals", token, withdrawal);
        assertEquals(200, debit.statusCode(), debit.body());
        assertEquals("10.34567890", mapper.readTree(debit.body()).get("wallet").get("available").asString());
        var old = APPS.get("portfolio-ledger-service");
        old.destroy();
        if (!old.waitFor(10, TimeUnit.SECONDS)) { old.destroyForcibly().waitFor(); }
        startApp("portfolio-ledger-service");
        // The gateway still holds the previous ledger port; direct retry verifies durable replay.
        var replay = walletHttp("portfolio-ledger-service", "POST", suffix, token, body);
        assertEquals(200, replay.statusCode(), replay.body());
        assertEquals(mapper.readTree(first.body()), mapper.readTree(replay.body()));
        assertEquals("10.34567890", mapper.readTree(walletHttp("portfolio-ledger-service", "GET", "/" + walletId, token, null).body()).get("available").asString());
        var oldGateway = APPS.get("api-gateway");
        oldGateway.destroy();
        if (!oldGateway.waitFor(10, TimeUnit.SECONDS)) { oldGateway.destroyForcibly().waitFor(); }
        startApp("api-gateway");
    }

    @Test
    void userServiceHasNoAccountFundingEndpointsAndPreservesArchivedBalances() throws Exception {
        UUID userId = createUser();
        UUID accountId = UUID.randomUUID();

        try (var connection = databaseConnection();
             var statement = connection.prepareStatement("insert into accounts (id, user_id, currency, balance) values (?, ?, 'USDT', 10)")) {
            statement.setObject(1, accountId);
            statement.setObject(2, userId);
            statement.executeUpdate();
        }

        for (String action : List.of("deposit", "withdraw")) {
            var request = HttpRequest.newBuilder(URI.create("http://localhost:" + PORTS.get("user-service") + "/api/v1/accounts/" + accountId + "/" + action))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", "application/json")
                    .method("PATCH", HttpRequest.BodyPublishers.ofString("{\"amount\":100}"))
                    .build();
            var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
            assertEquals(404, response.statusCode(), response.body());
        }

        try (var connection = databaseConnection(); var statement = connection.prepareStatement("select balance from accounts where id = ?")) {
            statement.setObject(1, accountId);
            try (var rows = statement.executeQuery()) {
                assertTrue(rows.next());
                assertEquals(new BigDecimal("10.00000000"), rows.getBigDecimal(1));
            }
        }
    }

    @Test
    void committedWalletSnapshotsReachKafkaFromTheLedgerScheduler() throws Exception {
        UUID userId = createUser();
        String token = walletToken(userId.toString(), Instant.now().plusSeconds(300));
        var mapper = tools.jackson.databind.json.JsonMapper.builder().build();
        var created = walletHttp("api-gateway", "POST", "", token, "{\"currency\":\"ETH\"}");
        assertEquals(201, created.statusCode(), created.body());
        String walletId = mapper.readTree(created.body()).get("walletId").asString();
        String body = "{\"operationId\":\"" + UUID.randomUUID() + "\",\"amount\":\"25.00000000\"}";
        assertEquals(200, walletHttp("api-gateway", "POST", "/" + walletId + "/simulated-deposits", token, body).statusCode());
        String topic = com.tj.common.event.WalletMessages.BALANCE_EVENTS;
        var events = new java.util.TreeMap<Long, com.tj.common.event.WalletMessages.BalanceChanged>();
        var codec = new com.tj.messaging.WalletBalanceMessageCodec();
        var properties = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed"
        );

        try (var consumer = new KafkaConsumer<>(properties, new StringDeserializer(), new StringDeserializer())) {
            consumer.assign(List.of(new org.apache.kafka.common.TopicPartition(topic, 0),
                    new org.apache.kafka.common.TopicPartition(topic, 1), new org.apache.kafka.common.TopicPartition(topic, 2)));
            consumer.seekToBeginning(consumer.assignment());
            Instant deadline = Instant.now().plusSeconds(30);

            while (Instant.now().isBefore(deadline) && events.size() < 2) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    if (walletId.equals(record.key())) {
                        var event = codec.decode(record.value());
                        events.put(event.walletVersion(), event);
                    }
                }
            }
        }

        assertEquals(List.of(0L, 1L), new ArrayList<>(events.keySet()));
        assertEquals("0.00000000", events.get(0L).available());
        assertEquals("25.00000000", events.get(1L).available());
        assertEquals("0.00000000", events.get(1L).locked());
        assertEquals(userId, events.get(1L).userId());
    }

    @Test
    void gatewayWalletFlowUsesOneLedgerWalletForFundingReservationAndWithdrawal() throws Exception {
        var mapper = tools.jackson.databind.json.JsonMapper.builder().build();
        String email = "wallet-flow-" + UUID.randomUUID() + "@test.local";
        String password = "Disposable-platform-wallet-password";
        var registered = authHttp("/register", mapper.writeValueAsString(Map.of("email", email, "password", password, "username", "wallet-flow")));
        assertEquals(200, registered.statusCode(), registered.body());
        UUID userId = UUID.fromString(mapper.readTree(registered.body()).get("userId").asString());
        var login = authHttp("/login", mapper.writeValueAsString(Map.of("email", email, "password", password)));
        assertEquals(200, login.statusCode(), login.body());
        String token = mapper.readTree(login.body()).get("token").asString();
        UUID accountId = UUID.randomUUID();

        try (var connection = databaseConnection();
             var statement = connection.prepareStatement("insert into accounts (id, user_id, currency, balance) values (?, ?, 'USDT', 9000)")) {
            statement.setObject(1, accountId);
            statement.setObject(2, userId);
            statement.executeUpdate();
        }

        var created = walletHttp("api-gateway", "POST", "", token, "{\"currency\":\"USDT\"}");
        assertEquals(201, created.statusCode(), created.body());
        String walletId = mapper.readTree(created.body()).get("walletId").asString();
        assertNotEquals(accountId.toString(), walletId);
        String deposit = mapper.writeValueAsString(Map.of("operationId", UUID.randomUUID(), "amount", "1000"));
        assertEquals(200, walletHttp("api-gateway", "POST", "/" + walletId + "/simulated-deposits", token, deposit).statusCode());
        UUID orderId = UUID.randomUUID();
        String command = mapper.writeValueAsString(Map.of("orderId", orderId, "symbol", "BTC_USDT",
                "side", "BUY", "type", "LIMIT", "price", "100", "quantity", "2"));
        var accepted = riskHttp("api-gateway", token, command);
        assertEquals(200, accepted.statusCode(), accepted.body());
        awaitMatching(orderId);
        assertWalletSnapshot(walletId, token, "800.00000000", "200.00000000");

        String withdrawal = mapper.writeValueAsString(Map.of("operationId", UUID.randomUUID(), "amount", "100"));
        var withdrawn = walletHttp("api-gateway", "POST", "/" + walletId + "/simulated-withdrawals", token, withdrawal);
        assertEquals(200, withdrawn.statusCode(), withdrawn.body());
        assertEquals("APPLIED", mapper.readTree(withdrawn.body()).get("outcome").asString());
        assertWalletSnapshot(walletId, token, "700.00000000", "200.00000000");

        String excessive = mapper.writeValueAsString(Map.of("operationId", UUID.randomUUID(), "amount", "800"));
        var rejected = walletHttp("api-gateway", "POST", "/" + walletId + "/simulated-withdrawals", token, excessive);
        assertEquals(200, rejected.statusCode(), rejected.body());
        assertEquals("INSUFFICIENT_FUNDS", mapper.readTree(rejected.body()).get("outcome").asString());
        var retried = riskHttp("api-gateway", token, command);
        assertEquals(200, retried.statusCode(), retried.body());
        assertTrue(retried.body().contains("ALREADY_ACCEPTED"));
        assertWalletSnapshot(walletId, token, "700.00000000", "200.00000000");
        var list = walletHttp("api-gateway", "GET", "", token, null);
        assertEquals(200, list.statusCode(), list.body());
        assertEquals(walletId, mapper.readTree(list.body()).get(0).get("walletId").asString());

        try (var connection = databaseConnection()) {
            try (var statement = connection.prepareStatement("select balance, reserved_balance from accounts where id = ?")) {
                statement.setObject(1, accountId);
                try (var rows = statement.executeQuery()) {
                    assertTrue(rows.next());
                    assertEquals(new BigDecimal("9000.00000000"), rows.getBigDecimal(1));
                    assertEquals(new BigDecimal("0.00000000"), rows.getBigDecimal(2));
                }
            }
            try (var statement = connection.prepareStatement("""
                    select w.id, r.remaining_amount from fund_reservation r
                    join wallet_balances w on w.user_id = r.user_id and w.currency = r.asset where r.order_id = ?
                    """)) {
                statement.setObject(1, orderId);
                try (var rows = statement.executeQuery()) {
                    assertTrue(rows.next());
                    assertEquals(UUID.fromString(walletId), rows.getObject(1, UUID.class));
                    assertEquals(new BigDecimal("200.00000000"), rows.getBigDecimal(2));
                }
            }
        }
    }

    @Test
    void admissionChecksJwtAndRejectsSpoofedOwnerThroughGatewayAndDirectHttp() throws Exception {
        UUID victim = createFundedWallet("1000");
        UUID attacker = createUser();
        UUID orderId = UUID.randomUUID();
        String body = orderCommand(orderId, victim, "BUY", "1");
        String attackerToken = walletToken(attacker.toString(), Instant.now().plusSeconds(300));

        for (String module : List.of("api-gateway", "order-risk-service")) {
            for (String invalid : new String[]{null, "bad-token", walletToken(attacker.toString(), Instant.now().minusSeconds(300)),
                    walletToken("not-a-uuid", Instant.now().plusSeconds(300))}) {
                var response = riskHttp(module, invalid, body);
                assertEquals(401, response.statusCode(), response.body());
            }
            var spoof = riskHttp(module, attackerToken, body);
            assertEquals(403, spoof.statusCode(), spoof.body());
            assertTrue(spoof.headers().firstValue("Content-Type").orElseThrow().startsWith("application/problem+json"));
        }
        var forged = HttpRequest.newBuilder(URI.create("http://localhost:" + PORTS.get("order-risk-service") + "/api/v1/risk"))
                .header("Content-Type", "application/json").header("X-User-Id", victim.toString())
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        assertEquals(401, HttpClient.newHttpClient().send(forged, HttpResponse.BodyHandlers.ofString()).statusCode());

        try (var connection = databaseConnection(); var statement = connection.prepareStatement("select count(*) from orders where id = ?")) {
            statement.setObject(1, orderId);
            try (var rows = statement.executeQuery()) { assertTrue(rows.next()); assertEquals(0, rows.getInt(1)); }
        }
    }

    @Test
    void allLegacyAccountReadsAndCreationAreRetiredAndLedgerRequiresJwt() throws Exception {
        UUID userId = createUser();
        String token = walletToken(userId.toString(), Instant.now().plusSeconds(300));
        String accountId = UUID.randomUUID().toString();
        String[][] requests = {
                {"POST", ""}, {"GET", "/" + accountId + "/balance"},
                {"GET", "/user/" + userId + "/balance?currency=USDT"},
                {"PATCH", "/" + accountId + "/deposit"}, {"PATCH", "/" + accountId + "/withdraw"}
        };
        for (String module : List.of("api-gateway", "portfolio-ledger-service", "user-service")) {
            for (String[] operation : requests) {
                var response = accountHttp(module, operation[0], operation[1], token);
                if (module.equals("user-service")) {
                    assertEquals(404, response.statusCode(), response.body());
                } else {
                    assertEquals(410, response.statusCode(), response.body());
                    assertTrue(response.headers().firstValue("Content-Type").orElseThrow().startsWith("application/problem+json"));
                    assertTrue(response.body().contains("/api/v1/wallets"));
                }
            }
        }
        assertEquals(401, accountHttp("portfolio-ledger-service", "GET", "/" + accountId + "/balance", null).statusCode());
        assertEquals(401, accountHttp("api-gateway", "GET", "/" + accountId + "/balance", null).statusCode());
        try (var connection = databaseConnection(); var statement = connection.prepareStatement("select count(*) from accounts where user_id = ?")) {
            statement.setObject(1, userId);
            try (var rows = statement.executeQuery()) { assertTrue(rows.next()); assertEquals(0, rows.getInt(1)); }
        }
    }

    @Test
    void ledgerIndependentlyProtectsWalletReadsAndBothFundingOperations() throws Exception {
        UUID owner = createFundedWallet("1000");
        String ownerToken = walletToken(owner.toString(), Instant.now().plusSeconds(300));
        String otherToken = walletToken(createUser().toString(), Instant.now().plusSeconds(300));
        String walletId;
        try (var connection = databaseConnection(); var statement = connection.prepareStatement("select id from wallet_balances where user_id = ? and currency = 'USDT'")) {
            statement.setObject(1, owner);
            try (var rows = statement.executeQuery()) { assertTrue(rows.next()); walletId = rows.getString(1); }
        }
        for (String module : List.of("api-gateway", "portfolio-ledger-service")) {
            assertEquals(401, walletHttp(module, "GET", "", null, null).statusCode());
            assertEquals(401, walletHttp(module, "GET", "/" + walletId, null, null).statusCode());
            assertEquals(404, walletHttp(module, "GET", "/" + walletId, otherToken, null).statusCode());
            for (String operation : List.of("simulated-deposits", "simulated-withdrawals")) {
                String body = "{\"operationId\":\"" + UUID.randomUUID() + "\",\"amount\":\"10\"}";
                assertEquals(401, walletHttp(module, "POST", "/" + walletId + "/" + operation, null, body).statusCode());
                assertEquals(404, walletHttp(module, "POST", "/" + walletId + "/" + operation, otherToken, body).statusCode());
            }
        }
        assertWalletSnapshot(walletId, ownerToken, "1000.00000000", "0.00000000");
    }

    private static void assertWalletSnapshot(String walletId, String token, String available, String locked) throws Exception {
        var mapper = tools.jackson.databind.json.JsonMapper.builder().build();
        for (String module : List.of("api-gateway", "portfolio-ledger-service")) {
            var response = walletHttp(module, "GET", "/" + walletId, token, null);
            assertEquals(200, response.statusCode(), response.body());
            var wallet = mapper.readTree(response.body());
            assertEquals(walletId, wallet.get("walletId").asString());
            assertEquals(available, wallet.get("available").asString());
            assertEquals(locked, wallet.get("locked").asString());
        }
    }

    private static HttpResponse<String> authHttp(String suffix, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + PORTS.get("api-gateway") + "/api/v1/auth" + suffix))
                .timeout(Duration.ofSeconds(15)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
        return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> accountHttp(String module, String method, String suffix, String token) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + PORTS.get(module) + "/api/v1/accounts" + suffix))
                .timeout(Duration.ofSeconds(15)).header("Content-Type", "application/json");
        if (token != null) { request.header("Authorization", "Bearer " + token); }
        return HttpClient.newHttpClient().send(request.method(method,
                method.equals("GET") ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString("{}")).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void legacyKafkaMessagesCannotReserveReleaseOrSettleFunds() throws Exception {
        UUID buyer = createUser();
        UUID seller = createUser();
        UUID buyOrder = UUID.randomUUID();
        UUID sellOrder = UUID.randomUUID();
        UUID strayOrder = UUID.randomUUID();
        UUID tradeId = UUID.randomUUID();
        try (var connection = databaseConnection()) {
            try (var statement = connection.prepareStatement("""
                    insert into accounts (user_id, currency, balance, reserved_balance)
                    values (?, 'USDT', 1000, 100), (?, 'BTC', 0, 0),
                           (?, 'BTC', 0, 1), (?, 'USDT', 0, 0)
                    """)) {
                statement.setObject(1, buyer); statement.setObject(2, buyer);
                statement.setObject(3, seller); statement.setObject(4, seller); statement.executeUpdate();
            }
            try (var statement = connection.prepareStatement("""
                    insert into wallet_balances (user_id, currency, available, locked)
                    values (?, 'USDT', 1000, 100), (?, 'BTC', 0, 0),
                           (?, 'BTC', 0, 1), (?, 'USDT', 0, 0)
                    """)) {
                statement.setObject(1, buyer); statement.setObject(2, buyer);
                statement.setObject(3, seller); statement.setObject(4, seller); statement.executeUpdate();
            }
            try (var statement = connection.prepareStatement("""
                    insert into orders (id, user_id, symbol, side, type, price, quantity)
                    values (?, ?, 'BTC_USDT', 'BUY', 'LIMIT', 100, 1),
                           (?, ?, 'BTC_USDT', 'SELL', 'LIMIT', 100, 1)
                    """)) {
                statement.setObject(1, buyOrder); statement.setObject(2, buyer);
                statement.setObject(3, sellOrder); statement.setObject(4, seller); statement.executeUpdate();
            }
            try (var statement = connection.prepareStatement("""
                    insert into fund_reservation (order_id, user_id, asset, amount, remaining_amount)
                    values (?, ?, 'USDT', 100, 100), (?, ?, 'BTC', 1, 1)
                    """)) {
                statement.setObject(1, buyOrder); statement.setObject(2, buyer);
                statement.setObject(3, sellOrder); statement.setObject(4, seller); statement.executeUpdate();
            }
        }
        var original = legacyFinancialState(buyer, seller);
        try (var admin = org.apache.kafka.clients.admin.Admin.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            var names = admin.listTopics().names().get(10, TimeUnit.SECONDS);
            var topics = new ArrayList<org.apache.kafka.clients.admin.NewTopic>();
            for (String topic : List.of("orders-topic", "trades-topic")) {
                if (!names.contains(topic)) { topics.add(new org.apache.kafka.clients.admin.NewTopic(topic, 1, (short) 1)); }
            }
            if (!topics.isEmpty()) { admin.createTopics(topics).all().get(10, TimeUnit.SECONDS); }
            try (var producer = new KafkaProducer<String, Object>(
                    Map.of("bootstrap.servers", KAFKA.getBootstrapServers()), new StringSerializer(), new JacksonJsonSerializer<>())) {
                producer.send(new ProducerRecord<>("orders-topic", strayOrder.toString(), new OrderPlacedEvent(
                        strayOrder, buyer, "BTC_USDT", OrderSide.BUY, OrderType.LIMIT,
                        new BigDecimal("100"), BigDecimal.ONE, Instant.now()))).get(10, TimeUnit.SECONDS);
                producer.send(new ProducerRecord<>("orders-topic", buyOrder.toString(), new com.tj.common.event.OrderCancelledEvent(
                        buyOrder, buyer, "BTC_USDT", new BigDecimal("50"), "USDT", Instant.now()))).get(10, TimeUnit.SECONDS);
                producer.send(new ProducerRecord<>("trades-topic", tradeId.toString(), new com.tj.common.event.TradeExecutedEvent(
                        tradeId, buyOrder, sellOrder, buyer, seller, "BTC_USDT",
                        new BigDecimal("100"), BigDecimal.ONE, Instant.now()))).get(10, TimeUnit.SECONDS);
            }
            Instant deadline = Instant.now().plusSeconds(5);
            do {
                assertEquals(original, legacyFinancialState(buyer, seller));
                var groups = admin.listConsumerGroups().all().get(10, TimeUnit.SECONDS);
                assertTrue(groups.stream().noneMatch(group -> List.of("user-service-group", "portfolio-service-group").contains(group.groupId())));
                Thread.sleep(200);
            } while (Instant.now().isBefore(deadline));
        }
        try (var connection = databaseConnection();
             var statement = connection.prepareStatement("select count(*) from orders where id = ?")) {
            statement.setObject(1, strayOrder);
            try (var rows = statement.executeQuery()) { assertTrue(rows.next()); assertEquals(0, rows.getInt(1)); }
        }
        try (var connection = databaseConnection();
             var statement = connection.prepareStatement("select count(*) from trades where id = ?")) {
            statement.setObject(1, tradeId);
            try (var rows = statement.executeQuery()) { assertTrue(rows.next()); assertEquals(0, rows.getInt(1)); }
        }
    }

    private static List<String> legacyFinancialState(UUID buyer, UUID seller) throws Exception {
        var result = new ArrayList<String>();
        try (var connection = databaseConnection()) {
            for (String sql : List.of(
                    "select row_to_json(a)::text from accounts a where user_id in (?, ?) order by id",
                    "select row_to_json(w)::text from wallet_balances w where user_id in (?, ?) order by id",
                    "select row_to_json(r)::text from fund_reservation r where user_id in (?, ?) order by order_id")) {
                try (var statement = connection.prepareStatement(sql)) {
                    statement.setObject(1, buyer); statement.setObject(2, seller);
                    try (var rows = statement.executeQuery()) { while (rows.next()) { result.add(rows.getString(1)); } }
                }
            }
        }
        return result;
    }

    @Test
    void confirmedCancellationReleasesReserveAndDoesNotBlockFollowingLimitOrders() throws Exception {
        UUID userId = createFundedWallet("1000");
        UUID orderId = UUID.randomUUID();
        UUID cancellationId = UUID.randomUUID();
        String token = walletToken(userId.toString(), Instant.now().plusSeconds(600));
        assertEquals(200, submitOrder(orderCommand(orderId, userId, "BUY", "1").replace("\"price\":\"100\"", "\"price\":\"1\"")).statusCode());
        awaitMatching(orderId);
        String body = "{\"cancellationId\":\"" + cancellationId + "\"}";
        var response = cancellationHttp("api-gateway", "POST", orderId, "", token, body, null);
        assertEquals(202,response.statusCode(),response.body());
        awaitCancellation(orderId,cancellationId,token,"CANCELLED");
        var repeated=cancellationHttp("portfolio-ledger-service","POST",orderId,"",token,body,null);
        assertEquals(202,repeated.statusCode(),repeated.body());
        UUID following = UUID.randomUUID();
        assertEquals(200, submitOrder(orderCommand(following, userId, "BUY", "1").replace("\"price\":\"100\"", "\"price\":\"1\"")).statusCode());
        awaitMatching(following);
        try (var connection = databaseConnection()) {
            try (var statement=connection.prepareStatement("select count(*) from outbox_event where correlation_id=?")) {
                statement.setObject(1,cancellationId);
                try(var rows=statement.executeQuery()){assertTrue(rows.next());assertEquals(1,rows.getInt(1));}
            }
            try (var statement = connection.prepareStatement("select available,locked from wallet_balances where user_id=? and currency='USDT'")) {
                statement.setObject(1,userId);
                try (var rows=statement.executeQuery()) {
                    assertTrue(rows.next());
                    assertEquals(0,new BigDecimal("999").compareTo(rows.getBigDecimal(1)));
                    assertEquals(0,BigDecimal.ONE.compareTo(rows.getBigDecimal(2)));
                }
            }
        }
    }

    @Test
    void partialExecutionIsSettledBeforeConfirmedCancellationReleasesTheRemainder() throws Exception {
        UUID buyer=createFundedWallet("1000");
        UUID seller=createUser();
        try(var connection=databaseConnection();var statement=connection.prepareStatement(
                "insert into wallet_balances(user_id,currency,available,locked) values (?,'ETH',1,0)")) {
            statement.setObject(1,seller);statement.executeUpdate();
        }
        UUID buy=UUID.randomUUID();
        String buyCommand=orderCommand(buy,buyer,"BUY","3").replace("BTC_USDT","ETH_USDT");
        assertEquals(200,submitOrder(buyCommand).statusCode());
        awaitMatching(buy);
        UUID sell=UUID.randomUUID();
        String sellCommand=orderCommand(sell,seller,"SELL","1").replace("BTC_USDT","ETH_USDT");
        assertEquals(200,submitOrder(sellCommand).statusCode());
        awaitMatching(sell);
        UUID cancellationId=UUID.randomUUID();
        String token=walletToken(buyer.toString(),Instant.now().plusSeconds(600));
        var requested=cancellationHttp("api-gateway","POST",buy,"",token,"{\"cancellationId\":\""+cancellationId+"\"}",null);
        assertEquals(202,requested.statusCode(),requested.body());
        awaitCancellation(buy,cancellationId,token,"CANCELLED");
        try(var connection=databaseConnection();var statement=connection.prepareStatement(
                "select o.status,o.filled_quantity,r.status,r.remaining_amount,w.available,w.locked "
                +"from orders o join fund_reservation r on r.order_id=o.id join wallet_balances w "
                +"on w.user_id=o.user_id and w.currency='USDT' where o.id=?")) {
            statement.setObject(1,buy);
            try(var rows=statement.executeQuery()) {
                assertTrue(rows.next());assertEquals("CANCELLED",rows.getString(1));
                assertEquals(0,BigDecimal.ONE.compareTo(rows.getBigDecimal(2)));
                assertEquals("RELEASED",rows.getString(3));assertEquals(0,rows.getBigDecimal(4).signum());
                assertEquals(0,new BigDecimal("900").compareTo(rows.getBigDecimal(5)));assertEquals(0,rows.getBigDecimal(6).signum());
            }
        }
        var repeated=cancellationHttp("api-gateway","POST",buy,"",token,"{\"cancellationId\":\""+cancellationId+"\"}",null);
        assertEquals(202,repeated.statusCode(),repeated.body());
    }

    private static void awaitCancellation(UUID orderId,UUID cancellationId,String token,String status) throws Exception {
        var mapper=tools.jackson.databind.json.JsonMapper.builder().build();
        Instant limit=Instant.now().plusSeconds(30);
        while(Instant.now().isBefore(limit)) {
            var response=cancellationHttp("api-gateway","GET",orderId,"/"+cancellationId,token,null,null);
            if(response.statusCode()==200 && status.equals(mapper.readTree(response.body()).get("status").asString())) return;
            Thread.sleep(100);
        }
        fail("Cancellation did not reach ledger settlement: "+cancellationId);
    }

    @Test
    void cancellationApiRejectsSpoofedOwnershipInvalidIdentityAndInvalidBodies() throws Exception {
        UUID owner = createFundedWallet("1000");
        UUID orderId = UUID.randomUUID();
        assertEquals(200, submitOrder(orderCommand(orderId, owner, "BUY", "1").replace("\"price\":\"100\"", "\"price\":\"1\"")).statusCode());
        UUID cancellationId = UUID.randomUUID();
        String body = "{\"cancellationId\":\"" + cancellationId + "\"}";
        String ownerToken = walletToken(owner.toString(), Instant.now().plusSeconds(600));
        String otherToken = walletToken(createUser().toString(), Instant.now().plusSeconds(600));

        for (String module : List.of("api-gateway", "portfolio-ledger-service")) {
            for (String invalid : new String[]{null, "bad-token", walletToken(owner.toString(), Instant.now().minusSeconds(300)),
                    walletToken("not-a-uuid", Instant.now().plusSeconds(300))}) {
                var response = cancellationHttp(module, "POST", orderId, "", invalid, body, owner.toString());
                assertEquals(401, response.statusCode(), response.body());
                assertTrue(response.headers().firstValue("Content-Type").orElseThrow().startsWith("application/problem+json"));
                assertEquals(401, cancellationHttp(module, "GET", orderId, "/" + cancellationId, invalid, null, owner.toString()).statusCode());
            }

            assertEquals(404, cancellationHttp(module, "POST", orderId, "", otherToken, body, owner.toString()).statusCode());
            assertEquals(404, cancellationHttp(module, "POST", UUID.randomUUID(), "", ownerToken, body, null).statusCode());
            for (String invalid : List.of("{}", "{\"cancellationId\":null}", "{\"cancellationId\":\"bad-id\"}",
                    body.replace("}", ",\"userId\":\"" + owner + "\"}"))) {
                assertEquals(400, cancellationHttp(module, "POST", orderId, "", ownerToken, invalid, null).statusCode());
            }
        }

        assertEquals(202, cancellationHttp("api-gateway", "POST", orderId, "", ownerToken, body, null).statusCode());
        awaitCancellation(orderId,cancellationId,ownerToken,"CANCELLED");
        for (String module : List.of("api-gateway", "portfolio-ledger-service")) {
            assertEquals(200, cancellationHttp(module, "GET", orderId, "/" + cancellationId, ownerToken, null, null).statusCode());
            assertEquals(404, cancellationHttp(module, "GET", orderId, "/" + cancellationId, otherToken, null, owner.toString()).statusCode());
            assertEquals(404, cancellationHttp(module, "GET", orderId, "/" + UUID.randomUUID(), ownerToken, null, null).statusCode());
        }
    }

    private static HttpResponse<String> cancellationHttp(String module, String method, UUID orderId, String suffix,
                                                         String token, String body, String spoofedOwner) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + PORTS.get(module)
                + "/api/v1/orders/" + orderId + "/cancellations" + suffix)).timeout(Duration.ofSeconds(15));
        if (token != null) {
            request.header("Authorization", "Bearer " + token);
        }
        if (spoofedOwner != null) {
            request.header("X-User-Id", spoofedOwner);
        }
        if (body != null) {
            request.header("Content-Type", "application/json");
        }
        return HttpClient.newHttpClient().send(request.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static HttpResponse<String> walletHttp(String module, String method, String suffix, String token, String body) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://localhost:" + PORTS.get(module) + "/api/v1/wallets" + suffix)).timeout(Duration.ofSeconds(15));

        if (token != null) {
            request.header("Authorization", "Bearer " + token);
        }

        if (body != null) {
            request.header("Content-Type", "application/json");
        }

        return HttpClient.newHttpClient().send(request.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String walletToken(String subject, Instant expiry) throws Exception {
        var encoder = java.util.Base64.getUrlEncoder().withoutPadding();
        var mapper = tools.jackson.databind.json.JsonMapper.builder().build();
        String header = encoder.encodeToString("{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        String payload = encoder.encodeToString(mapper.writeValueAsBytes(Map.of("sub", subject, "exp", expiry.getEpochSecond())));
        String content = header + "." + payload;
        var mac = javax.crypto.Mac.getInstance("HmacSHA256");
        mac.init(new javax.crypto.spec.SecretKeySpec("platform-smoke-test-secret-at-least-32-bytes-long".getBytes(java.nio.charset.StandardCharsets.UTF_8), "HmacSHA256"));

        return content + "." + encoder.encodeToString(mac.doFinal(content.getBytes(java.nio.charset.StandardCharsets.US_ASCII)));
    }

    private static Connection databaseConnection() throws Exception {
        return DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
    }

    private static UUID createUser() throws Exception {
        UUID userId = UUID.randomUUID();
        try (var connection = databaseConnection();
             var statement = connection.prepareStatement("insert into users (id, email, password_hash) values (?, ?, ?)")) {
            statement.setObject(1, userId);
            statement.setString(2, userId + "@reservation.test");
            statement.setString(3, "test-fixture-password-hash");
            assertEquals(1, statement.executeUpdate());
        }
        return userId;
    }

    private static UUID createFundedWallet(String available) throws Exception {
        UUID userId = createUser();
        try (var connection = databaseConnection();
             var statement = connection.prepareStatement("""
                     insert into wallet_balances (user_id, currency, available, locked, created_at, updated_at)
                     values (?, 'USDT', ?, 0, timestamptz '2000-01-01 00:00:00+00', timestamptz '2000-01-01 00:00:00+00')
                     """)) {
            statement.setObject(1, userId);
            statement.setBigDecimal(2, new BigDecimal(available));
            assertEquals(1, statement.executeUpdate());
        }
        return userId;
    }

}
