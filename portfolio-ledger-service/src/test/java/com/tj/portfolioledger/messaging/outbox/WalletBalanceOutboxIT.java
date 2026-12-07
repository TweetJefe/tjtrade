package com.tj.portfolioledger.messaging.outbox;

import com.tj.common.event.WalletMessages;
import com.tj.portfolioledger.repository.WalletBalanceOutboxRepository;
import com.tj.portfolioledger.repository.OutboxPublishCursorRepository;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.DirectoryResourceAccessor;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class WalletBalanceOutboxIT {

    private static final Path ROOT = Path.of(System.getProperty("project.root"));
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(System.getProperty("postgres.image"));
    private static final KafkaContainer KAFKA = new KafkaContainer(System.getProperty("kafka.image"))
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");
    private static AnnotationConfigApplicationContext context;
    private static DataSource dataSource;
    private static JdbcTemplate jdbc;
    private static TransactionTemplate transaction;
    private static WalletBalanceOutboxPublisher publisher;

    @BeforeAll
    static void startDatabaseAndServices() throws Exception {
        String configuredHost = System.getenv("DOCKER_HOST");

        if (configuredHost != null && !configuredHost.isBlank()) {
            assertEquals(URI.create(configuredHost), DockerClientFactory.instance().getTransportConfig().getDockerHost());
        }

        DockerClientFactory.instance().client().pingCmd().exec();
        POSTGRES.start();
        KAFKA.start();

        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(WalletMessages.BALANCE_EVENTS, 3, (short) 1)))
                    .all().get(15, TimeUnit.SECONDS);
        }

        var warmup = producerProperties();
        warmup.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "warmup-" + UUID.randomUUID());
        warmup.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 15000L);

        try (var producer = new KafkaProducer<String, String>(warmup, new StringSerializer(), new StringSerializer())) {
            producer.initTransactions();
        }

        var source = new PGSimpleDataSource();
        source.setUrl(POSTGRES.getJdbcUrl());
        source.setUser(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());
        source.setOptions("-c statement_timeout=15000 -c lock_timeout=12000");
        dataSource = source;
        jdbc = new JdbcTemplate(dataSource);

        for (String module : List.of("user-service", "portfolio-ledger-service")) {
            try (var connection = dataSource.getConnection();
                 var resources = new DirectoryResourceAccessor(ROOT.resolve(module).resolve("src/main/resources"))) {
                var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));

                try (var migration = new Liquibase("db/changelog/db.changelog-master.xml", resources, database)) {
                    migration.update(new Contexts(), new LabelExpression());
                }
            }
        }

        context = new AnnotationConfigApplicationContext();
        context.registerBean(DataSource.class, () -> dataSource);
        context.registerBean(DSLContext.class, () -> DSL.using(
                new TransactionAwareDataSourceProxy(dataSource), SQLDialect.POSTGRES
        ));
        context.registerBean(FencedCommandProducerFactory.class,
                () -> new FencedCommandProducerFactory(producerProperties(), "publisher-it"));
        context.register(TransactionConfiguration.class, WalletBalanceOutboxRepository.class, OutboxPublishCursorRepository.class,
                OutboxPublicationCoordinator.class, WalletBalanceMessageCodec.class, WalletBalanceOutboxPublisher.class);
        context.refresh();
        publisher = context.getBean(WalletBalanceOutboxPublisher.class);
        transaction = new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
        transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    @AfterAll
    static void stopDatabaseAndServices() {
        if (context != null) {
            context.close();
        }

        KAFKA.stop();
        POSTGRES.stop();
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    static class TransactionConfiguration {

        @Bean
        PlatformTransactionManager transactionManager(DataSource source) {
            var manager = new DataSourceTransactionManager(source);
            manager.setValidateExistingTransaction(true);

            return manager;
        }
    }

    @Test
    void publishesCreationAndBalanceChangesInWalletVersionOrder() throws Exception {
        String key = symbol();
        UUID walletId = append(key);
        jdbc.update("update wallet_balances set available = 12.34567890, locked = 2 where id = ?", walletId);
        assertTrue(context.getBean(WalletBalanceOutboxRepository.class).pendingWallets(100).contains(key));
        assertTrue(publisher.publishNext(key));
        assertTrue(publisher.publishNext(key));
        assertFalse(publisher.publishNext(key));
        var codec = context.getBean(WalletBalanceMessageCodec.class);
        var events = values(key, 2).stream().map(codec::decode).toList();
        assertEquals(List.of(0L, 1L), events.stream().map(WalletMessages.BalanceChanged::walletVersion).toList());
        assertEquals("12.34567890", events.getLast().available());
        assertEquals("2.00000000", events.getLast().locked());
        assertNotEquals(events.getFirst().eventId(), events.getLast().eventId());
        assertEquals(2L, position(key));
    }

    @Test
    void kafkaFailureRetainsStableEventForRetry() throws Exception {
        String key = symbol();
        append(key);
        var failed = publisher(new FencedCommandProducerFactory(Map.of("bootstrap.servers", "127.0.0.1:1"), "publisher-it"));
        assertThrows(Exception.class, () -> failed.publishNext(key));
        assertEquals(0L, position(key));
        assertTrue(publisher.publishNext(key));
        assertEquals(1, values(key, 1).size());
    }

    @Test
    void brokerCommitFollowedBySqlFailureReplaysIdenticalEvent() throws Exception {
        String key = symbol();
        UUID walletId = append(key);
        jdbc.execute("alter table wallet_balance_outbox add constraint force_wallet_receipt_failure check (wallet_id <> '"
                + walletId + "' or published_at is null)");

        try {
            assertThrows(Exception.class, () -> publisher.publishNext(key));
            assertEquals(0L, position(key));
        } finally {
            jdbc.execute("alter table wallet_balance_outbox drop constraint force_wallet_receipt_failure");
        }

        assertTrue(publisher.publishNext(key));
        var events = values(key, 2);
        assertEquals(events.getFirst(), events.getLast());
        assertEquals(1L, position(key));
    }

    @Test
    void concurrentPublishersAndMissingVersionCannotSkipAnEvent() throws Exception {
        String key = symbol();
        append(key);
        var start = new CountDownLatch(1);

        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> { start.await(); return publisher.publishNext(key); });
            var second = executor.submit(() -> { start.await(); return publisher.publishNext(key); });
            start.countDown();
            assertNotEquals(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS));
        }

        assertEquals(1, values(key, 1).size());
        String gap = symbol();
        UUID walletId = append(gap);
        jdbc.update("delete from wallet_balance_outbox where wallet_id = ?", walletId);
        assertThrows(Exception.class, () -> publisher.publishNext(gap));
        assertEquals(0L, position(gap));
    }

    @Test
    void eventInsertFailureRollsBackMoneyAndVersion() {
        String key = symbol();
        UUID walletId = append(key);
        jdbc.execute("alter table wallet_balance_outbox add constraint force_wallet_event_failure check (available <> 17)");

        try {
            assertThrows(RuntimeException.class, () -> jdbc.update("update wallet_balances set available = 17 where id = ?", walletId));
        } finally {
            jdbc.execute("alter table wallet_balance_outbox drop constraint force_wallet_event_failure");
        }

        assertEquals(BigDecimal.ZERO.setScale(8), jdbc.queryForObject("select available from wallet_balances where id = ?", BigDecimal.class, walletId));
        assertEquals(0L, jdbc.queryForObject("select wallet_version from wallet_balances where id = ?", Long.class, walletId));
        assertEquals(1, jdbc.queryForObject("select count(*) from wallet_balance_outbox where wallet_id = ?", Integer.class, walletId));
    }

    @Test
    void projectionRejectsStaleAndDuplicateSnapshots() throws Exception {
        String key = symbol();
        UUID walletId = append(key);
        jdbc.update("update wallet_balances set available = 20 where id = ?", walletId);
        publisher.publishNext(key);
        publisher.publishNext(key);
        var codec = context.getBean(WalletBalanceMessageCodec.class);
        var messages = values(key, 2);
        var newer = codec.decode(messages.getLast());
        var older = codec.decode(messages.getFirst());
        try (var connection = dataSource.getConnection(); var ddl = connection.createStatement()) {
            ddl.execute("create temporary table balance_projection (wallet_id uuid primary key, version bigint not null, available numeric(28,8) not null)");
            for (var event : List.of(newer, older, newer)) {
                try (var statement = connection.prepareStatement("""
                        insert into balance_projection values (?, ?, ?)
                        on conflict (wallet_id) do update set version = excluded.version, available = excluded.available
                        where balance_projection.version < excluded.version
                        """)) {
                    statement.setObject(1, event.walletId());
                    statement.setLong(2, event.walletVersion());
                    statement.setBigDecimal(3, new BigDecimal(event.available()));
                    statement.executeUpdate();
                }
            }
            try (var rows = ddl.executeQuery("select version, available from balance_projection")) {
                assertTrue(rows.next());
                assertEquals(1L, rows.getLong(1));
                assertEquals(new BigDecimal("20.00000000"), rows.getBigDecimal(2));
            }
        }
    }

    @Test
    void stableTransactionalIdFencesOldProducerAndHidesAbortedData() throws Exception {
        String symbol = symbol();
        var factory = context.getBean(FencedCommandProducerFactory.class);
        var old = factory.open(WalletMessages.BALANCE_EVENTS, symbol);
        var replacement = factory.open(WalletMessages.BALANCE_EVENTS, symbol);

        try {
            old.initTransactions();
            old.beginTransaction();
            old.send(new ProducerRecord<>(WalletMessages.BALANCE_EVENTS, symbol, "old-uncommitted")).get(2, TimeUnit.SECONDS);
            replacement.initTransactions();
            assertThrows(KafkaException.class, old::commitTransaction);
            replacement.beginTransaction();
            replacement.send(new ProducerRecord<>(WalletMessages.BALANCE_EVENTS, symbol, "new-committed")).get(2, TimeUnit.SECONDS);
            replacement.commitTransaction();

            assertEquals(List.of("new-committed"), values(symbol, 1));
        } finally {
            old.close(Duration.ofSeconds(1));
            replacement.close(Duration.ofSeconds(1));
        }
    }

    @Test
    void sessionLossDuringFencingCannotSendUsingStaleCursor() throws Exception {
        String symbol = symbol();
        append(symbol);
        var paused = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var backend = new AtomicInteger();
        var delayedFactory = new FencedCommandProducerFactory(producerProperties(), "publisher-it") {
            @Override
            public KafkaProducer<String, String> open(String stream, String aggregateKey) {
                var properties = producerProperties();
                properties.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId(stream, aggregateKey));

                return new KafkaProducer<>(properties, new StringSerializer(), new StringSerializer()) {
                    @Override
                    public void initTransactions() {
                        super.initTransactions();
                        backend.set(jdbc.queryForObject("select pg_backend_pid()", Integer.class));
                        paused.countDown();

                        try {
                            if (!release.await(8, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("Delayed producer was not released");
                            }
                        } catch (InterruptedException exception) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(exception);
                        }
                    }
                };
            }
        };

        try (var executor = Executors.newSingleThreadExecutor()) {
            var old = executor.submit(() -> publisher(delayedFactory).publishNext(symbol));

            try {
                assertTrue(paused.await(8, TimeUnit.SECONDS));
                assertEquals(Boolean.TRUE, jdbc.queryForObject("select pg_terminate_backend(?, 5000)", Boolean.class, backend.get()));
                assertTrue(publisher.publishNext(symbol));
            } finally {
                release.countDown();
            }

            assertThrows(ExecutionException.class, () -> old.get(10, TimeUnit.SECONDS));
        }

        assertEquals(1L, position(symbol));
        assertEquals(1, values(symbol, 1).size());
    }

    private static WalletBalanceOutboxPublisher publisher(FencedCommandProducerFactory factory) {
        return new WalletBalanceOutboxPublisher(context.getBean(WalletBalanceOutboxRepository.class), context.getBean(OutboxPublishCursorRepository.class),
                context.getBean(OutboxPublicationCoordinator.class), context.getBean(WalletBalanceMessageCodec.class), factory);
    }

    private static Map<String, Object> producerProperties() {
        return new HashMap<>(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()));
    }

    private static UUID append(String key) {
        UUID walletId = UUID.fromString(key);
        UUID userId = UUID.randomUUID();
        transaction.executeWithoutResult(status -> {
            jdbc.update("insert into users (id, email, password_hash) values (?, ?, 'fixture')", userId, userId + "@wallet-events.test");
            jdbc.update("insert into wallet_balances (id, user_id, currency) values (?, ?, 'USDT')", walletId, userId);
        });

        return walletId;
    }

    private static long position(String symbol) {
        return jdbc.queryForObject("select last_published_sequence from outbox_publish_cursor where stream = ? and aggregate_key = ?",
                Long.class, WalletMessages.BALANCE_EVENTS, symbol);
    }

    private static List<String> values(String symbol, int expected) {
        Map<String, Object> properties = Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false, ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        var result = new ArrayList<String>();

        try (var consumer = new KafkaConsumer<>(properties, new StringDeserializer(), new StringDeserializer())) {
            consumer.assign(List.of(new TopicPartition(WalletMessages.BALANCE_EVENTS, 0),
                    new TopicPartition(WalletMessages.BALANCE_EVENTS, 1), new TopicPartition(WalletMessages.BALANCE_EVENTS, 2)));
            consumer.seekToBeginning(consumer.assignment());
            Instant limit = Instant.now().plusSeconds(12);

            while (Instant.now().isBefore(limit) && result.size() < expected) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    if (symbol.equals(record.key())) {
                        result.add(record.value());
                    }
                }
            }
        }

        assertEquals(expected, result.size());

        return result;
    }

    private static String symbol() {
        return UUID.randomUUID().toString();
    }
}
