package com.tj.matchingengine.service;

import com.tj.common.enums.OrderSide;
import com.tj.common.enums.OrderType;
import com.tj.common.event.OrderPlacedEvent;
import com.tj.common.event.OrderCancellationRequested;
import com.tj.common.event.MatchingResults;
import com.tj.messaging.OrderCancellationMessageCodec;
import com.tj.messaging.CancellationResultMessageCodec;
import com.tj.common.event.TradingMessages;
import com.tj.matchingengine.repository.MatchingRepository;
import com.tj.messaging.OrderPlacedMessageCodec;
import com.tj.messaging.MatchingResultMessageCodec;
import com.tj.messaging.MatchingResultIds;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.DirectoryResourceAccessor;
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
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class MatchingCancellationIT {

    private static final Path ROOT = Path.of(System.getProperty("project.root"));
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(System.getProperty("postgres.image"));
    private static final OrderPlacedMessageCodec CODEC = new OrderPlacedMessageCodec();
    private static AnnotationConfigApplicationContext context;
    private static DataSource dataSource;
    private static JdbcTemplate jdbc;
    private static MatchingCommandService service;

    @BeforeAll
    static void startDatabaseAndServices() throws Exception {
        String configuredHost = System.getenv("DOCKER_HOST");

        if (configuredHost != null && !configuredHost.isBlank()) {
            assertEquals(URI.create(configuredHost), DockerClientFactory.instance().getTransportConfig().getDockerHost());
        }

        DockerClientFactory.instance().client().pingCmd().exec();
        POSTGRES.start();

        var source = new PGSimpleDataSource();
        source.setUrl(POSTGRES.getJdbcUrl());
        source.setUser(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());
        source.setOptions("-c statement_timeout=15000 -c lock_timeout=12000");
        dataSource = source;
        jdbc = new JdbcTemplate(dataSource);

        for (String module : List.of("matching-engine-service")) {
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
        context.register(TransactionConfiguration.class, MatchingRepository.class, MatchingCommandService.class);
        context.registerBean(JdbcTemplate.class, () -> jdbc);
        context.refresh();
        service = context.getBean(MatchingCommandService.class);
    }

    @AfterAll
    static void stopDatabaseAndServices() {
        if (context != null) {
            context.close();
        }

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

    private static final OrderCancellationMessageCodec CANCEL = new OrderCancellationMessageCodec();
    private static final CancellationResultMessageCodec RESULTS = new CancellationResultMessageCodec();

    @Test
    void cancellationRemovesOnlyTheUnfilledRemainderAndProducesAResultBeforeFollowingOrders() {
        String symbol = symbol();
        var sell = place(symbol, 1, OrderSide.SELL, "3");
        service.apply(symbol, CODEC.encode(sell));
        service.apply(symbol, CODEC.encode(place(symbol, 2, OrderSide.BUY, "1")));
        var cancel = cancel(symbol, 3, sell);
        assertTrue(service.apply(symbol, CANCEL.encode(cancel)));
        var result = result(cancel.eventId());
        assertEquals(MatchingResults.CancellationOutcome.CANCELLED, result.outcome());
        assertNull(result.reason());
        assertEquals(0, new BigDecimal("2").compareTo(result.cancelledQuantity()));
        assertEquals(cancel.payload().cancellationId(), result.cancellationId());
        assertEquals(sell.correlationId(), result.orderId());
        assertEquals(0, remaining(sell.correlationId()).signum());
        assertEquals(0, new BigDecimal("2").compareTo(jdbc.queryForObject("select cancelled_quantity from matching_order where order_id=?", BigDecimal.class, sell.correlationId())));
        var buy = place(symbol, 4, OrderSide.BUY, "2");
        assertTrue(service.apply(symbol, CODEC.encode(buy)));
        assertTrue(new MatchingResultMessageCodec().decodeBatch(payload(buy.eventId())).fills().isEmpty());
        assertHistory(symbol, 4);
    }

    @Test
    void aFullyFilledOrderProducesARejectionWithoutCreatingASequenceGap() {
        String symbol = symbol();
        var buy = place(symbol, 1, OrderSide.BUY, "1");
        service.apply(symbol, CODEC.encode(buy));
        service.apply(symbol, CODEC.encode(place(symbol, 2, OrderSide.SELL, "1")));
        var cancel = cancel(symbol, 3, buy);
        assertTrue(service.apply(symbol, CANCEL.encode(cancel)));
        assertRejection(cancel, MatchingResults.CancellationReason.ORDER_FILLED);
        service.apply(symbol, CODEC.encode(place(symbol, 4, OrderSide.SELL, "1")));
        assertHistory(symbol, 4);
    }

    @Test
    void missingWrongOwnerAndAlreadyCancelledTargetsAllHaveDurableRejectionResults() {
        String symbol = symbol();
        var order = place(symbol, 2, OrderSide.BUY, "1");
        var missing = cancel(symbol, 1, order);
        assertTrue(service.apply(symbol, CANCEL.encode(missing)));
        assertRejection(missing, MatchingResults.CancellationReason.ORDER_NOT_FOUND);
        service.apply(symbol, CODEC.encode(order));
        var own = cancel(symbol, 3, order);
        var wrongOwner = new TradingMessages.Envelope<>(own.eventId(), own.eventType(), 1, own.stream(), symbol,
                3L, own.correlationId(), own.occurredAt(), new OrderCancellationRequested(own.correlationId(),
                order.correlationId(), UUID.randomUUID(), symbol, own.occurredAt()));
        service.apply(symbol, CANCEL.encode(wrongOwner));
        assertRejection(wrongOwner, MatchingResults.CancellationReason.OWNER_MISMATCH);
        assertEquals(0, BigDecimal.ONE.compareTo(remaining(order.correlationId())));
        var success = cancel(symbol, 4, order);
        service.apply(symbol, CANCEL.encode(success));
        var repeatedIntent = cancel(symbol, 5, order);
        service.apply(symbol, CANCEL.encode(repeatedIntent));
        assertRejection(repeatedIntent, MatchingResults.CancellationReason.ORDER_CANCELLED);
        String otherMarket = symbol();
        var wrongMarket = cancel(otherMarket, 1, order);
        service.apply(otherMarket, CANCEL.encode(wrongMarket));
        assertRejection(wrongMarket, MatchingResults.CancellationReason.ORDER_NOT_FOUND);
        assertHistory(symbol, 5);
        assertHistory(otherMarket, 1);
    }

    @Test
    void duplicateSuccessAndRejectionSurviveServiceRestartWithoutNewResults() {
        for (boolean exists : List.of(true, false)) {
            String symbol = symbol();
            var order = place(symbol, 1, OrderSide.BUY, "2");
            if (exists) service.apply(symbol, CODEC.encode(order));
            var cancel = cancel(symbol, exists ? 2 : 1, order);
            service.apply(symbol, CANCEL.encode(cancel));
            String saved = payload(cancel.eventId());
            context.close();
            context = new AnnotationConfigApplicationContext();
            context.registerBean(DataSource.class, () -> dataSource);
            context.registerBean(JdbcTemplate.class, () -> jdbc);
            context.register(TransactionConfiguration.class, MatchingRepository.class, MatchingCommandService.class);
            context.refresh();
            service = context.getBean(MatchingCommandService.class);
            assertFalse(service.apply(symbol, CANCEL.encode(cancel)));
            assertEquals(saved, payload(cancel.eventId()));
            assertHistory(symbol, exists ? 2 : 1);
        }
    }

    @Test
    void failuresToPersistSuccessOrRejectionRollBackBookInboxAndCursorTogether() {
        for (boolean exists : List.of(true, false)) {
            String symbol = symbol();
            var order = place(symbol, 1, OrderSide.BUY, "2");
            if (exists) service.apply(symbol, CODEC.encode(order));
            var cancel = cancel(symbol, exists ? 2 : 1, order);
            jdbc.execute("alter table matching_result_outbox add constraint forced_cancel_result_failure check (command_event_id <> '" + cancel.eventId() + "')");
            try {
                assertThrows(RuntimeException.class, () -> service.apply(symbol, CANCEL.encode(cancel)));
                assertHistory(symbol, exists ? 1 : 0);
                if (exists) assertEquals(0, new BigDecimal("2").compareTo(remaining(order.correlationId())));
            } finally {
                jdbc.execute("alter table matching_result_outbox drop constraint forced_cancel_result_failure");
            }
            assertTrue(service.apply(symbol, CANCEL.encode(cancel)));
            assertFalse(service.apply(symbol, CANCEL.encode(cancel)));
        }
    }

    @Test
    void concurrentDuplicateCancellationAppliesOneEffectAndOneResult() throws Exception {
        String symbol = symbol();
        var order = place(symbol, 1, OrderSide.BUY, "1");
        service.apply(symbol, CODEC.encode(order));
        var cancel = cancel(symbol, 2, order);
        try (var pool = Executors.newFixedThreadPool(2)) {
            var start = new CountDownLatch(1);
            var first = pool.submit(() -> { start.await(); return service.apply(symbol, CANCEL.encode(cancel)); });
            var second = pool.submit(() -> { start.await(); return service.apply(symbol, CANCEL.encode(cancel)); });
            start.countDown();
            assertNotEquals(first.get(15, TimeUnit.SECONDS), second.get(15, TimeUnit.SECONDS));
        }
        assertHistory(symbol, 2);
        assertEquals(0, remaining(order.correlationId()).signum());
    }

    @Test
    void changedDuplicatesGapsWrongKeysAndMissingResultsFailWithoutAdvancing() {
        String symbol = symbol();
        var order = place(symbol, 1, OrderSide.BUY, "1");
        service.apply(symbol, CODEC.encode(order));
        var cancel = cancel(symbol, 2, order);
        assertThrows(IllegalArgumentException.class, () -> service.apply("OTHER_USDT", CANCEL.encode(cancel)));
        assertThrows(IllegalStateException.class, () -> service.apply(symbol, CANCEL.encode(cancel(symbol, 3, order))));
        service.apply(symbol, CANCEL.encode(cancel));
        String changed = CANCEL.encode(cancel).replace(order.payload().userId().toString(), UUID.randomUUID().toString());
        assertThrows(IllegalStateException.class, () -> service.apply(symbol, changed));
        jdbc.update("delete from matching_result_outbox where command_event_id=?", cancel.eventId());
        assertThrows(IllegalStateException.class, () -> service.apply(symbol, CANCEL.encode(cancel)));
        assertEquals(2L, jdbc.queryForObject("select last_sequence from matching_market where symbol=?", Long.class, symbol));
    }

    @Test
    void listenerAcknowledgesBusinessRejectionAfterCommitButNeverAcknowledgesPersistenceFailure() {
        String symbol = symbol();
        var unknown = place(symbol, 1, OrderSide.BUY, "1");
        var cancel = cancel(symbol, 1, unknown);
        var listener = new com.tj.matchingengine.kafka.MatchingEngineKafkaListener(service);
        var acknowledged = new java.util.concurrent.atomic.AtomicBoolean();
        listener.handle(new org.apache.kafka.clients.consumer.ConsumerRecord<>(TradingMessages.MATCHING_COMMANDS, 0, 0L, symbol, CANCEL.encode(cancel)), () -> {
            assertFalse(org.springframework.transaction.support.TransactionSynchronizationManager.isActualTransactionActive());
            assertRejection(cancel, MatchingResults.CancellationReason.ORDER_NOT_FOUND);
            acknowledged.set(true);
        });
        assertTrue(acknowledged.get());
        var next = cancel(symbol, 2, unknown);
        jdbc.execute("alter table matching_result_outbox add constraint forced_ack_failure check (command_event_id <> '" + next.eventId() + "')");
        acknowledged.set(false);
        try {
            assertThrows(RuntimeException.class, () -> listener.handle(new org.apache.kafka.clients.consumer.ConsumerRecord<>(
                    TradingMessages.MATCHING_COMMANDS, 0, 1L, symbol, CANCEL.encode(next)), () -> acknowledged.set(true)));
            assertFalse(acknowledged.get());
            assertHistory(symbol, 1);
        } finally { jdbc.execute("alter table matching_result_outbox drop constraint forced_ack_failure"); }
    }

    @Test
    void concurrentTradeAndCancellationFollowTheirAllocatedSequenceRegardlessOfScheduling() throws Exception {
        for (boolean cancelFirst : List.of(true, false)) {
            String symbol = symbol();
            var order = place(symbol, 1, OrderSide.BUY, "1");
            service.apply(symbol, CODEC.encode(order));
            var cancel = cancel(symbol, cancelFirst ? 2 : 3, order);
            var sell = place(symbol, cancelFirst ? 3 : 2, OrderSide.SELL, "1");
            String earlier = cancelFirst ? CANCEL.encode(cancel) : CODEC.encode(sell);
            String later = cancelFirst ? CODEC.encode(sell) : CANCEL.encode(cancel);
            try (var pool = Executors.newFixedThreadPool(2)) {
                var start = new CountDownLatch(1);
                var a = pool.submit(() -> { start.await(); return service.apply(symbol, earlier); });
                var b = pool.submit(() -> {
                    start.await();
                    try { return service.apply(symbol, later); }
                    catch (IllegalStateException gap) { return false; }
                });
                start.countDown();
                assertTrue(a.get(15, TimeUnit.SECONDS));
                if (!b.get(15, TimeUnit.SECONDS)) assertTrue(service.apply(symbol, later));
            }
            if (cancelFirst) {
                assertEquals(MatchingResults.CancellationOutcome.CANCELLED, result(cancel.eventId()).outcome());
                assertTrue(new MatchingResultMessageCodec().decodeBatch(payload(sell.eventId())).fills().isEmpty());
            } else assertRejection(cancel, MatchingResults.CancellationReason.ORDER_FILLED);
            assertHistory(symbol, 3);
        }
    }

    private static void assertRejection(TradingMessages.Envelope<OrderCancellationRequested> command, MatchingResults.CancellationReason reason) {
        var result = result(command.eventId());
        assertEquals(MatchingResults.CancellationOutcome.REJECTED, result.outcome());
        assertEquals(reason, result.reason());
        assertEquals(0, result.cancelledQuantity().signum());
    }

    private static void assertHistory(String symbol, int count) {
        assertEquals(count, jdbc.queryForObject("select count(*) from matching_inbox where symbol=?", Integer.class, symbol));
        assertEquals(count, jdbc.queryForObject("select count(*) from matching_result_outbox where symbol=?", Integer.class, symbol));
        assertEquals(count, jdbc.queryForObject("select coalesce(max(last_sequence),0) from matching_market where symbol=?", Integer.class, symbol));
        assertEquals(java.util.stream.LongStream.rangeClosed(1,count).boxed().toList(),
                jdbc.queryForList("select sequence from matching_result_outbox where symbol=? order by sequence", Long.class, symbol));
    }

    private static String payload(UUID commandId) {
        return jdbc.queryForObject("select payload::text from matching_result_outbox where command_event_id=?", String.class, commandId);
    }
    private static MatchingResults.Cancellation result(UUID commandId) { return RESULTS.decodeResult(payload(commandId)); }
    private static BigDecimal remaining(UUID orderId) {
        return jdbc.queryForObject("select remaining_quantity from matching_order where order_id=?", BigDecimal.class, orderId);
    }
    private static String symbol() { return "T"+UUID.randomUUID().toString().replace("-", "").substring(0,8).toUpperCase()+"_USDT"; }
    private static TradingMessages.Envelope<OrderPlacedEvent> place(String symbol, long seq, OrderSide side, String quantity) {
        UUID id=UUID.randomUUID(); Instant time=Instant.parse("2026-12-10T12:00:00Z");
        return new TradingMessages.Envelope<>(UUID.randomUUID(),TradingMessages.ORDER_PLACED,1,TradingMessages.MATCHING_COMMANDS,
                symbol,seq,id,time,new OrderPlacedEvent(id,UUID.randomUUID(),symbol,side,OrderType.LIMIT,new BigDecimal("100"),new BigDecimal(quantity),time));
    }
    private static TradingMessages.Envelope<OrderCancellationRequested> cancel(String symbol, long seq, TradingMessages.Envelope<OrderPlacedEvent> order) {
        UUID id=UUID.randomUUID(); Instant time=Instant.parse("2026-12-10T12:01:00Z");
        return new TradingMessages.Envelope<>(UUID.randomUUID(),TradingMessages.ORDER_CANCELLATION_REQUESTED,1,TradingMessages.MATCHING_COMMANDS,
                symbol,seq,id,time,new OrderCancellationRequested(id,order.correlationId(),order.payload().userId(),symbol,time));
    }
}
