package com.tj.matchingengine.messaging.outbox;

import com.tj.common.enums.OrderSide;
import com.tj.common.enums.OrderType;
import com.tj.common.event.MatchingResults;
import com.tj.common.event.OrderPlacedEvent;
import com.tj.common.event.OrderCancellationRequested;
import com.tj.messaging.OrderCancellationMessageCodec;
import com.tj.messaging.CancellationResultMessageCodec;
import com.tj.common.event.TradingMessages;
import com.tj.matchingengine.repository.MatchingRepository;
import com.tj.matchingengine.repository.MatchingResultOutboxRepository;
import com.tj.matchingengine.service.MatchingCommandService;
import com.tj.messaging.MatchingResultIds;
import com.tj.messaging.MatchingResultMessageCodec;
import com.tj.messaging.OrderPlacedMessageCodec;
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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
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

class MatchingResultOutboxPublisherIT {

    private static final Path ROOT = Path.of(System.getProperty("project.root"));
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(System.getProperty("postgres.image"));
    private static final KafkaContainer KAFKA = new KafkaContainer(System.getProperty("kafka.image"))
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");
    private static final MatchingResultMessageCodec CODEC = new MatchingResultMessageCodec();
    private static final String LEGACY = "LEGACY_USDT";
    private static AnnotationConfigApplicationContext context;
    private static DataSource source;
    private static JdbcTemplate jdbc;
    private static MatchingCommandService matching;
    private static MatchingResultOutboxPublisher publisher;
    private static UUID legacyEventId;
    private static String legacyPayload;

    @BeforeAll
    static void start() throws Exception {
        String host = System.getenv("DOCKER_HOST");

        if (host != null && !host.isBlank()) {
            assertEquals(URI.create(host), DockerClientFactory.instance().getTransportConfig().getDockerHost());
        }

        DockerClientFactory.instance().client().pingCmd().exec();
        POSTGRES.start();
        KAFKA.start();

        try (var admin = AdminClient.create(properties())) {
            admin.createTopics(List.of(new NewTopic(MatchingResults.RESULTS, 3, (short) 1)))
                    .all().get(15, TimeUnit.SECONDS);
        }

        var warmup = properties();
        warmup.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "warmup-" + UUID.randomUUID());
        warmup.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 15000L);

        try (var producer = new KafkaProducer<String, String>(warmup, new StringSerializer(), new StringSerializer())) {
            producer.initTransactions();
        }

        var database = new PGSimpleDataSource();
        database.setUrl(POSTGRES.getJdbcUrl());
        database.setUser(POSTGRES.getUsername());
        database.setPassword(POSTGRES.getPassword());
        database.setOptions("-c statement_timeout=15000 -c lock_timeout=12000");
        source = database;
        jdbc = new JdbcTemplate(source);
        migrate(1);
        UUID commandEventId = UUID.randomUUID();
        legacyEventId = MatchingResultIds.eventId(commandEventId);
        legacyPayload = CODEC.encodeBatch(new MatchingResults.Batch(legacyEventId, commandEventId,
                UUID.randomUUID(), LEGACY, 1, BigDecimal.ONE, List.of()));
        jdbc.update("insert into matching_market (symbol, last_sequence) values (?, 1)", LEGACY);
        jdbc.update("insert into matching_result_outbox (event_id, command_event_id, symbol, sequence, payload) values (?, ?, ?, 1, ?::jsonb)",
                legacyEventId, commandEventId, LEGACY, legacyPayload);
        legacyPayload = jdbc.queryForObject("select payload::text from matching_result_outbox where event_id = ?", String.class, legacyEventId);
        UUID legacyOrder = CODEC.decodeBatch(legacyPayload).orderId();
        jdbc.update("insert into matching_order(order_id,user_id,symbol,side,price,quantity,remaining_quantity,accepted_sequence,created_at) "
                + "values (?,? ,?,'BUY',100,1,1,1,current_timestamp)", legacyOrder, UUID.randomUUID(), LEGACY);
        jdbc.update("insert into matching_inbox(consumer,event_id,payload_hash,symbol,sequence,order_id) values (?,? ,?,? ,1,?)",
                MatchingRepository.CONSUMER, commandEventId, "0".repeat(64), LEGACY, legacyOrder);
        migrate(0);
        migrate(0);
        context = new AnnotationConfigApplicationContext();
        context.registerBean(DataSource.class, () -> source);
        context.registerBean(JdbcTemplate.class, () -> jdbc);
        context.registerBean(MatchingResultProducerFactory.class, () -> new MatchingResultProducerFactory(properties(), "publisher-it"));
        context.register(Transactions.class, MatchingRepository.class, MatchingCommandService.class,
                MatchingResultOutboxRepository.class, MatchingResultPublicationCoordinator.class, MatchingResultOutboxPublisher.class);
        context.refresh();
        matching = context.getBean(MatchingCommandService.class);
        publisher = context.getBean(MatchingResultOutboxPublisher.class);
    }

    @AfterAll
    static void stop() {
        if (context != null) {
            context.close();
        }

        KAFKA.stop();
        POSTGRES.stop();
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    static class Transactions {
        @Bean
        PlatformTransactionManager transactionManager(DataSource dataSource) {
            var manager = new DataSourceTransactionManager(dataSource);
            manager.setValidateExistingTransaction(true);

            return manager;
        }
    }

    @Test
    void migrationBackfillsZeroAndPublishesExistingResultsWithoutRewritingThem() throws Exception {
        assertEquals(0L, position(LEGACY));
        assertEquals("MatchingCompleted", jdbc.queryForObject("select event_type from matching_result_outbox where event_id=?", String.class, legacyEventId));
        assertEquals("OrderPlaced", jdbc.queryForObject("select command_type from matching_inbox where symbol=?", String.class, LEGACY));
        assertEquals(0, jdbc.queryForObject("select cancelled_quantity from matching_order where symbol=?", BigDecimal.class, LEGACY).signum());
        assertEquals(legacyPayload, jdbc.queryForObject("select payload::text from matching_result_outbox where event_id = ?", String.class, legacyEventId));
        assertTrue(publisher.publishNext(LEGACY));
        assertEquals(legacyEventId, CODEC.decode(LEGACY, values(LEGACY, 1).getFirst()).eventId());
        assertEquals(1L, position(LEGACY));
    }

    @Test
    void publishesEmptyAndFilledResultsInSequenceWithPersistedMetadata() throws Exception {
        String symbol = symbol();
        append(symbol, 1, OrderSide.BUY, "1");
        append(symbol, 2, OrderSide.SELL, "1");
        assertTrue(publisher.publishNext(symbol));
        assertTrue(publisher.publishNext(symbol));
        assertFalse(publisher.publishNext(symbol));
        var messages = values(symbol, 2);
        var first = CODEC.decode(symbol, messages.getFirst());
        var second = CODEC.decode(symbol, messages.getLast());
        assertEquals(List.of(1L, 2L), List.of(first.sequence(), second.sequence()));
        assertTrue(first.payload().fills().isEmpty());
        assertEquals(1, second.payload().fills().size());
        assertEquals(2L, position(symbol));
        assertEquals(2, publishedCount(symbol));
        assertEquals(first.occurredAt(), jdbc.queryForObject("select created_at from matching_result_outbox where event_id = ?",
                java.time.OffsetDateTime.class, first.eventId()).toInstant());
        assertFalse(replacement(context.getBean(MatchingResultProducerFactory.class), 524288).publishNext(symbol));
    }

    @Test
    void kafkaFailureLeavesTheResultPendingForAStableRetry() throws Exception {
        String symbol = symbol();
        append(symbol, 1, OrderSide.BUY, "1");
        var unavailable = replacement(new MatchingResultProducerFactory(Map.of("bootstrap.servers", "127.0.0.1:1"), "publisher-it"), 524288);
        assertThrows(Exception.class, () -> unavailable.publishNext(symbol));
        assertEquals(0L, position(symbol));
        assertEquals(0, publishedCount(symbol));
        assertTrue(publisher.publishNext(symbol));
        assertEquals(1, values(symbol, 1).size());
    }

    @Test
    void brokerCommitBeforeSqlFailureProducesAnIdenticalDuplicateBeforeTheNextResult() throws Exception {
        String symbol = symbol();
        append(symbol, 1, OrderSide.BUY, "1");
        append(symbol, 2, OrderSide.BUY, "1");
        jdbc.execute("alter table matching_result_outbox add constraint forced_receipt_failure check (symbol <> '" + symbol + "' or published_at is null)");

        try {
            assertThrows(Exception.class, () -> publisher.publishNext(symbol));
            assertEquals(0L, position(symbol));
            assertEquals(0, publishedCount(symbol));
            assertEquals(1, values(symbol, 1).size());
        } finally {
            jdbc.execute("alter table matching_result_outbox drop constraint forced_receipt_failure");
        }

        assertTrue(publisher.publishNext(symbol));
        assertTrue(publisher.publishNext(symbol));
        var messages = values(symbol, 3);
        assertEquals(messages.get(0), messages.get(1));
        assertEquals(List.of(1L, 1L, 2L), messages.stream().map(json -> CODEC.decode(json).sequence()).toList());
        assertEquals(2L, position(symbol));
    }

    @Test
    void publicationLockSkipsOtherPublishersButDoesNotBlockMatching() throws Exception {
        String symbol = symbol();
        append(symbol, 1, OrderSide.BUY, "1");
        var held = new CountDownLatch(1);
        var release = new CountDownLatch(1);

        try (var executor = Executors.newSingleThreadExecutor()) {
            var owner = executor.submit(() -> context.getBean(MatchingResultPublicationCoordinator.class).tryRun(symbol, cursor -> {
                held.countDown();
                assertTrue(release.await(8, TimeUnit.SECONDS));
            }));

            try {
                assertTrue(held.await(8, TimeUnit.SECONDS));
                assertFalse(publisher.publishNext(symbol));
                append(symbol, 2, OrderSide.BUY, "1");
            } finally {
                release.countDown();
            }

            assertTrue(owner.get(10, TimeUnit.SECONDS));
        }

        assertTrue(publisher.publishNext(symbol));
        assertTrue(publisher.publishNext(symbol));
        assertEquals(2, values(symbol, 2).size());
    }

    @Test
    void gapsAndConflictingPayloadMetadataCannotBeSkipped() {
        String gap = symbol();
        append(gap, 1, OrderSide.BUY, "1");
        append(gap, 2, OrderSide.BUY, "1");
        jdbc.update("delete from matching_result_outbox where symbol = ? and sequence = 1", gap);
        assertThrows(IllegalStateException.class, () -> publisher.publishNext(gap));
        assertEquals(0L, position(gap));
        assertEquals(0, publishedCount(gap));
        String corrupt = symbol();
        append(corrupt, 1, OrderSide.BUY, "1");
        jdbc.update("update matching_result_outbox set payload = jsonb_set(payload, '{symbol}', to_jsonb('OTHER_USDT'::text)) where symbol = ?", corrupt);
        assertThrows(IllegalStateException.class, () -> publisher.publishNext(corrupt));
        assertEquals(0L, position(corrupt));
        assertEquals(0, publishedCount(corrupt));
    }

    @Test
    void oversizedBatchStaysPendingAndIsNeverTruncatedOrSkipped() throws Exception {
        String symbol = symbol();
        append(symbol, 1, OrderSide.BUY, "1");
        append(symbol, 2, OrderSide.BUY, "1");
        append(symbol, 3, OrderSide.SELL, "2");
        var small = replacement(context.getBean(MatchingResultProducerFactory.class), 1024);
        assertTrue(small.publishNext(symbol));
        assertTrue(small.publishNext(symbol));
        assertThrows(IllegalStateException.class, () -> small.publishNext(symbol));
        assertEquals(2L, position(symbol));
        assertEquals(2, publishedCount(symbol));
        assertTrue(publisher.publishNext(symbol));
        assertEquals(2, CODEC.decode(values(symbol, 3).getLast()).payload().fills().size());
    }

    @Test
    void stableTransactionalIdFencesOldProducerAndHidesAbortedRecords() throws Exception {
        String symbol = symbol();
        var factory = context.getBean(MatchingResultProducerFactory.class);
        var old = factory.open(symbol);
        var current = factory.open(symbol);

        try {
            old.initTransactions();
            old.beginTransaction();
            old.send(new ProducerRecord<>(MatchingResults.RESULTS, symbol, "uncommitted")).get(2, TimeUnit.SECONDS);
            current.initTransactions();
            assertThrows(KafkaException.class, old::commitTransaction);
            current.beginTransaction();
            current.send(new ProducerRecord<>(MatchingResults.RESULTS, symbol, "committed")).get(2, TimeUnit.SECONDS);
            current.commitTransaction();
            assertEquals(List.of("committed"), values(symbol, 1));
        } finally {
            old.close(Duration.ofSeconds(1));
            current.close(Duration.ofSeconds(1));
        }
    }

    @Test
    void lostSqlSessionCannotPublishFromAStaleCursorAfterTakeover() throws Exception {
        String symbol = symbol();
        append(symbol, 1, OrderSide.BUY, "1");
        append(symbol, 2, OrderSide.BUY, "1");
        var paused = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var backend = new AtomicInteger();
        var delayedFactory = new MatchingResultProducerFactory(properties(), "publisher-it") {
            @Override
            public KafkaProducer<String, String> open(String key) {
                var config = properties();
                config.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId(key));

                return new KafkaProducer<>(config, new StringSerializer(), new StringSerializer()) {
                    @Override
                    public void initTransactions() {
                        super.initTransactions();
                        backend.set(jdbc.queryForObject("select pg_backend_pid()", Integer.class));
                        paused.countDown();

                        try {
                            if (!release.await(8, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("Paused publisher was not released");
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
            var old = executor.submit(() -> replacement(delayedFactory, 524288).publishNext(symbol));

            try {
                assertTrue(paused.await(8, TimeUnit.SECONDS));
                assertEquals(Boolean.TRUE, jdbc.queryForObject("select pg_terminate_backend(?, 5000)", Boolean.class, backend.get()));
                assertTrue(publisher.publishNext(symbol));
                assertTrue(publisher.publishNext(symbol));
            } finally {
                release.countDown();
            }

            assertThrows(ExecutionException.class, () -> old.get(10, TimeUnit.SECONDS));
        }

        assertEquals(2L, position(symbol));
        assertEquals(List.of(1L, 2L), values(symbol, 2).stream().map(json -> CODEC.decode(json).sequence()).toList());
    }

    @Test
    void successfulAndRejectedCancellationsShareTheResultSequenceWithPlacements() throws Exception {
        String symbol = symbol();
        var order = append(symbol, 1, OrderSide.BUY, "2");
        var success = cancel(symbol, 2, order);
        var rejected = cancel(symbol, 3, order);
        append(symbol, 4, OrderSide.SELL, "1");
        for (int i=0; i<4; i++) assertTrue(publisher.publishNext(symbol));
        assertFalse(publisher.publishNext(symbol));
        var messages = values(symbol, 4);
        var codec = new CancellationResultMessageCodec();
        var firstCancel = codec.decode(symbol, messages.get(1));
        var secondCancel = codec.decode(symbol, messages.get(2));
        assertEquals(List.of(1L,2L,3L,4L), List.of(CODEC.decode(messages.get(0)).sequence(),
                firstCancel.sequence(), secondCancel.sequence(), CODEC.decode(messages.get(3)).sequence()));
        assertEquals(success.correlationId(), firstCancel.correlationId());
        assertEquals(success.eventId(), firstCancel.payload().commandEventId());
        assertEquals(order.correlationId(), firstCancel.payload().orderId());
        assertEquals(MatchingResults.CancellationOutcome.CANCELLED, firstCancel.payload().outcome());
        assertEquals(0, new BigDecimal("2").compareTo(firstCancel.payload().cancelledQuantity()));
        assertEquals(rejected.correlationId(), secondCancel.correlationId());
        assertEquals(MatchingResults.CancellationOutcome.REJECTED, secondCancel.payload().outcome());
        assertEquals(MatchingResults.CancellationReason.ORDER_CANCELLED, secondCancel.payload().reason());
        assertTrue(CODEC.decode(messages.get(3)).payload().fills().isEmpty());
        assertEquals(4L, position(symbol));
    }

    @Test
    void filledOrderRejectionIsPublishedAndSqlFailureReplaysItBeforeLaterResults() throws Exception {
        String symbol = symbol();
        var order = append(symbol, 1, OrderSide.BUY, "1");
        append(symbol, 2, OrderSide.SELL, "1");
        var cancel = cancel(symbol, 3, order);
        append(symbol, 4, OrderSide.BUY, "1");
        assertTrue(publisher.publishNext(symbol));
        assertTrue(publisher.publishNext(symbol));
        jdbc.execute("alter table matching_result_outbox add constraint forced_cancel_receipt_failure check (event_id <> '"
                + MatchingResultIds.eventId(cancel.eventId()) + "' or published_at is null)");
        try {
            assertThrows(Exception.class, () -> publisher.publishNext(symbol));
            assertEquals(2L, position(symbol));
            var rejected = new CancellationResultMessageCodec().decode(symbol, values(symbol,3).get(2));
            assertEquals(MatchingResults.CancellationOutcome.REJECTED, rejected.payload().outcome());
            assertEquals(MatchingResults.CancellationReason.ORDER_FILLED, rejected.payload().reason());
            assertEquals(2, publishedCount(symbol));
        } finally { jdbc.execute("alter table matching_result_outbox drop constraint forced_cancel_receipt_failure"); }
        var restarted = replacement(context.getBean(MatchingResultProducerFactory.class), 524288);
        assertTrue(restarted.publishNext(symbol));
        assertTrue(restarted.publishNext(symbol));
        var messages = values(symbol,5);
        assertEquals(messages.get(2), messages.get(3));
        assertEquals(4L, CODEC.decode(messages.get(4)).sequence());
        assertEquals(4L, position(symbol));
    }

    @Test
    void cancellationResultSurvivesKafkaFailureAndCorruptOutcomesCannotBeSkipped() throws Exception {
        String symbol = symbol();
        var order = append(symbol, 1, OrderSide.BUY, "1");
        cancel(symbol, 2, order);
        append(symbol, 3, OrderSide.SELL, "1");
        assertTrue(publisher.publishNext(symbol));
        var failing = replacement(new MatchingResultProducerFactory(Map.of("bootstrap.servers", "127.0.0.1:1"), "publisher-it"), 524288);
        assertThrows(Exception.class, () -> failing.publishNext(symbol));
        assertEquals(1L, position(symbol));
        String saved = jdbc.queryForObject("select payload::text from matching_result_outbox where symbol=? and sequence=2", String.class, symbol);
        jdbc.update("update matching_result_outbox set payload=jsonb_set(payload,'{cancelledQuantity}','0'::jsonb) where symbol=? and sequence=2",symbol);
        assertThrows(IllegalArgumentException.class, () -> publisher.publishNext(symbol));
        assertEquals(1L, position(symbol));
        jdbc.update("update matching_result_outbox set payload=?::jsonb where symbol=? and sequence=2",saved,symbol);
        assertTrue(publisher.publishNext(symbol));
        assertTrue(publisher.publishNext(symbol));
        assertEquals(MatchingResults.CancellationOutcome.CANCELLED,
                new CancellationResultMessageCodec().decode(symbol,values(symbol,3).get(1)).payload().outcome());
        assertEquals(3L, position(symbol));
    }

    private static TradingMessages.Envelope<OrderCancellationRequested> cancel(String symbol, long sequence,
            TradingMessages.Envelope<OrderPlacedEvent> order) {
        UUID cancellationId=UUID.randomUUID();
        Instant time=Instant.parse("2026-12-10T12:01:00Z");
        var command=new TradingMessages.Envelope<>(UUID.randomUUID(),TradingMessages.ORDER_CANCELLATION_REQUESTED,1,
                TradingMessages.MATCHING_COMMANDS,symbol,sequence,cancellationId,time,
                new OrderCancellationRequested(cancellationId,order.correlationId(),order.payload().userId(),symbol,time));
        assertTrue(matching.apply(symbol,new OrderCancellationMessageCodec().encode(command)));
        return command;
    }

    private static void migrate(int count) throws Exception {
        try (var connection = source.getConnection();
             var resources = new DirectoryResourceAccessor(ROOT.resolve("matching-engine-service/src/main/resources"))) {
            var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));

            try (var migration = new Liquibase("db/changelog/db.changelog-master.xml", resources, database)) {
                if (count > 0) {
                    migration.update(count, new Contexts(), new LabelExpression());
                } else {
                    migration.update(new Contexts(), new LabelExpression());
                }

                migration.validate();
            }
        }
    }

    private static MatchingResultOutboxPublisher replacement(MatchingResultProducerFactory factory, int limit) {
        return new MatchingResultOutboxPublisher(context.getBean(MatchingResultOutboxRepository.class),
                context.getBean(MatchingResultPublicationCoordinator.class), factory, limit);
    }

    private static Map<String, Object> properties() {
        return new HashMap<>(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()));
    }

    private static TradingMessages.Envelope<OrderPlacedEvent> append(String symbol, long sequence, OrderSide side, String quantity) {
        UUID orderId = UUID.randomUUID();
        Instant now = Instant.parse("2026-12-08T12:00:00Z");
        var message = new TradingMessages.Envelope<>(UUID.randomUUID(), TradingMessages.ORDER_PLACED, 1,
                TradingMessages.MATCHING_COMMANDS, symbol, sequence, orderId, now,
                new OrderPlacedEvent(orderId, UUID.randomUUID(), symbol, side, OrderType.LIMIT,
                        new BigDecimal("100"), new BigDecimal(quantity), now));
        assertTrue(matching.apply(symbol, new OrderPlacedMessageCodec().encode(message)));
        return message;
    }

    private static long position(String symbol) {
        return jdbc.queryForObject("select last_published_sequence from matching_result_publish_cursor where symbol = ?", Long.class, symbol);
    }

    private static int publishedCount(String symbol) {
        return jdbc.queryForObject("select count(*) from matching_result_outbox where symbol = ? and published_at is not null", Integer.class, symbol);
    }

    private static List<String> values(String symbol, int expected) {
        var config = new HashMap<String, Object>(properties());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        var values = new ArrayList<String>();

        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.assign(List.of(new TopicPartition(MatchingResults.RESULTS, 0), new TopicPartition(MatchingResults.RESULTS, 1),
                    new TopicPartition(MatchingResults.RESULTS, 2)));
            consumer.seekToBeginning(consumer.assignment());
            Instant deadline = Instant.now().plusSeconds(12);

            while (Instant.now().isBefore(deadline) && values.size() < expected) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    if (symbol.equals(record.key())) {
                        values.add(record.value());
                    }
                }
            }
        }

        assertEquals(expected, values.size());

        return values;
    }

    private static String symbol() {
        return "T" + UUID.randomUUID().toString().replace("-", "").substring(0, 8).toUpperCase() + "_USDT";
    }
}
