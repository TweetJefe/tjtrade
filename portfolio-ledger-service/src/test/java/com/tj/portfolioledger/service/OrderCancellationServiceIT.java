package com.tj.portfolioledger.service;

import com.tj.portfolioledger.dto.response.OrderCancellationResponses.*;
import com.tj.portfolioledger.exception.OrderCancellationException;
import com.tj.portfolioledger.repository.OrderCancellationRepository;
import com.tj.portfolioledger.repository.OutboxRepository;
import com.tj.portfolioledger.repository.OutboxPublishCursorRepository;
import com.tj.portfolioledger.messaging.outbox.OrderCancellationOutboxWriter;
import com.tj.portfolioledger.messaging.outbox.OutboxWriter;
import com.tj.portfolioledger.messaging.outbox.OrderPlacedMessageCodec;
import com.tj.common.event.TradingMessages;
import com.tj.messaging.OrderCancellationMessageCodec;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.DirectoryResourceAccessor;
import org.jooq.DSLContext;
import org.jooq.SQLDialect;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.*;
import org.postgresql.ds.PGSimpleDataSource;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.tj.portfolioledger.exception.OrderCancellationException.Reason.*;
import static org.junit.jupiter.api.Assertions.*;

class OrderCancellationServiceIT {
    private static final Path ROOT = Path.of(System.getProperty("project.root"));
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(System.getProperty("postgres.image"));
    private static AnnotationConfigApplicationContext context;
    private static JdbcTemplate jdbc;
    private static OrderCancellationService service;
    private static TransactionTemplate transaction;
    private UUID userId;
    private UUID orderId;

    @BeforeAll
    static void start() throws Exception {
        POSTGRES.start();
        var source = new PGSimpleDataSource();
        source.setUrl(POSTGRES.getJdbcUrl());
        source.setUser(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());
        source.setOptions("-c statement_timeout=15000 -c lock_timeout=12000");
        jdbc = new JdbcTemplate(source);

        for (String module : List.of("user-service", "portfolio-ledger-service")) {
            try (var connection = source.getConnection();
                 var resources = new DirectoryResourceAccessor(ROOT.resolve(module).resolve("src/main/resources"))) {
                var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));

                try (var migration = new Liquibase("db/changelog/db.changelog-master.xml", resources, database)) {
                    migration.update(new Contexts(), new LabelExpression());
                    migration.validate();
                }
            }
        }

        context = new AnnotationConfigApplicationContext();
        context.registerBean(DataSource.class, () -> source);
        context.registerBean(DSLContext.class, () -> DSL.using(new TransactionAwareDataSourceProxy(source), SQLDialect.POSTGRES));
        context.register(Transactions.class, OrderCancellationRepository.class, OrderCancellationService.class,
                OrderCancellationOutboxWriter.class, OutboxRepository.class, OutboxPublishCursorRepository.class,
                OutboxWriter.class, OrderPlacedMessageCodec.class);
        context.refresh();
        service = context.getBean(OrderCancellationService.class);
        transaction = new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
        transaction.setIsolationLevel(org.springframework.transaction.TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    @AfterAll
    static void stop() {
        if (context != null) {
            context.close();
        }

        POSTGRES.stop();
    }

    @BeforeEach
    void fixture() {
        jdbc.execute("truncate users, wallet_balances, outbox_event, outbox_sequence, outbox_publish_cursor cascade");
        userId = UUID.randomUUID();
        jdbc.update("insert into users(id, email, password_hash) values (?, ?, 'fixture')", userId, userId + "@cancellation.test");
        jdbc.update("insert into wallet_balances(user_id, currency, available, locked) values (?, 'USDT', 900, 100)", userId);
        orderId = order("NEW", "0");
        jdbc.update("insert into fund_reservation(order_id, user_id, asset, amount, remaining_amount) values (?, ?, 'USDT', 100, 100)", orderId, userId);
    }

    @Test
    void retryAndReadPreserveTheOriginalReceiptAndAllFinancialState() {
        var before = state();
        UUID cancellationId = UUID.randomUUID();
        var first = service.request(userId, orderId, cancellationId);
        assertEquals(CancellationStatus.REQUESTED, first.status());
        assertNull(first.reason());
        assertNotNull(first.requestedAt());
        var command = new OrderCancellationMessageCodec().decode(command(cancellationId).get("payload").toString());
        assertEquals(cancellationId, command.correlationId());
        assertEquals(cancellationId, command.payload().cancellationId());
        assertEquals(orderId, command.payload().orderId());
        assertEquals(userId, command.payload().userId());
        assertEquals("BTC_USDT", command.aggregateKey());
        assertEquals(first.requestedAt().toInstant(), command.occurredAt());
        assertEquals(first.requestedAt().toInstant(), command.payload().requestedAt());
        var savedCommand = command(cancellationId);
        assertEquals(first, service.request(userId, orderId, cancellationId));
        assertEquals(first, service.find(userId, orderId, cancellationId));
        assertEquals(savedCommand, command(cancellationId));
        assertQueue(1, 1);
        assertEquals(1, count());
        assertEquals(before, state());
    }

    @Test
    void partiallyFilledOrderCanRequestCancellationWithoutReleasingItsRemainder() {
        jdbc.update("update orders set status='PARTIALLY_FILLED', filled_quantity=0.4 where id=?", orderId);
        jdbc.update("update fund_reservation set remaining_amount=60 where order_id=?", orderId);
        jdbc.update("update wallet_balances set locked=60 where user_id=?", userId);
        var before = state();
        assertEquals(CancellationStatus.REQUESTED, service.request(userId, orderId, UUID.randomUUID()).status());
        assertEquals(before, state());
    }

    @Test
    void ownershipAndIdBindingAreCheckedWithoutLeakingForeignRequests() {
        UUID cancellationId = UUID.randomUUID();
        service.request(userId, orderId, cancellationId);
        UUID otherOrder = order("NEW", "0");
        reason(IDEMPOTENCY_CONFLICT, () -> service.request(userId, otherOrder, cancellationId));
        UUID attacker = UUID.randomUUID();
        reason(NOT_FOUND, () -> service.request(attacker, orderId, cancellationId));
        reason(NOT_FOUND, () -> service.find(attacker, orderId, cancellationId));
        reason(NOT_FOUND, () -> service.find(userId, otherOrder, cancellationId));
        reason(NOT_FOUND, () -> service.request(userId, UUID.randomUUID(), UUID.randomUUID()));
        reason(NOT_FOUND, () -> service.find(userId, orderId, UUID.randomUUID()));
        assertEquals(1, count());
    }

    @Test
    void anotherOwnersGlobalIdentityCannotBeReboundToAnOwnedOrder() {
        UUID cancellationId = UUID.randomUUID();
        service.request(userId, orderId, cancellationId);
        UUID otherUser = UUID.randomUUID();
        jdbc.update("insert into users(id, email, password_hash) values (?, ?, 'fixture')", otherUser, otherUser + "@cancellation.test");
        UUID ownedByOther = UUID.randomUUID();
        jdbc.update("insert into orders(id, user_id, symbol, side, type, price, quantity) values (?, ?, 'BTC_USDT', 'BUY', 'LIMIT', 100, 1)", ownedByOther, otherUser);
        reason(NOT_FOUND, () -> service.request(otherUser, ownedByOther, cancellationId));
        assertEquals(1, count());
    }

    @Test
    void terminalRejectionsAreDurableEvenIfTheOrderStateLaterChanges() {
        for (String status : List.of("FILLED", "CANCELLED", "REJECTED")) {
            UUID terminal = order(status, status.equals("FILLED") ? "1" : "0");
            UUID cancellationId = UUID.randomUUID();
            var first = service.request(userId, terminal, cancellationId);
            assertEquals(CancellationStatus.REJECTED, first.status());
            assertEquals(RejectionReason.valueOf("ORDER_" + status), first.reason());
            jdbc.update("update orders set status='NEW', filled_quantity=0 where id=?", terminal);
            assertEquals(first, service.request(userId, terminal, cancellationId));
            assertEquals(first, service.find(userId, terminal, cancellationId));
        }
        assertQueue(0, 0);
    }

    @Test
    void aRecordedRequestDoesNotClaimOrPreventLaterExecution() {
        UUID cancellationId = UUID.randomUUID();
        var first = service.request(userId, orderId, cancellationId);
        jdbc.update("update orders set status='FILLED', filled_quantity=quantity where id=?", orderId);
        assertEquals(first, service.request(userId, orderId, cancellationId));
        assertEquals(RejectionReason.ORDER_FILLED, service.request(userId, orderId, UUID.randomUUID()).reason());
    }

    @Test
    void concurrentRetriesCreateOneRequestAndReturnOneStableReceipt() throws Exception {
        UUID cancellationId = UUID.randomUUID();
        var before = state();
        var results = concurrent(() -> service.request(userId, orderId, cancellationId),
                () -> service.request(userId, orderId, cancellationId));
        assertEquals(results.get(0), results.get(1));
        assertQueue(1, 1);
        assertEquals(1, count());
        assertEquals(before, state());
    }

    @Test
    void competingIdentitiesOnOneOrderHaveOneAcceptedAndOneDurableRejection() throws Exception {
        UUID firstId = UUID.randomUUID();
        UUID secondId = UUID.randomUUID();
        var results = concurrent(() -> service.request(userId, orderId, firstId),
                () -> service.request(userId, orderId, secondId));
        assertEquals(1, results.stream().filter(r -> r.status() == CancellationStatus.REQUESTED).count());
        var rejected = results.stream().filter(r -> r.status() == CancellationStatus.REJECTED).findFirst().orElseThrow();
        assertEquals(RejectionReason.ALREADY_REQUESTED, rejected.reason());
        assertEquals(rejected, service.request(userId, orderId, rejected.cancellationId()));
        assertEquals(2, count());
        assertQueue(1, 1);
    }

    @Test
    void concurrentReuseAcrossOrdersHasOneWinnerWithoutOverwritingItsBinding() throws Exception {
        UUID otherOrder = order("NEW", "0");
        UUID cancellationId = UUID.randomUUID();
        try (var pool = Executors.newFixedThreadPool(2)) {
            var start = new CountDownLatch(1);
            var first = pool.submit(() -> attempt(start, orderId, cancellationId));
            var second = pool.submit(() -> attempt(start, otherOrder, cancellationId));
            start.countDown();
            assertEquals(1, first.get(20, TimeUnit.SECONDS) + second.get(20, TimeUnit.SECONDS));
        }

        assertEquals(1, count());
    }

    @Test
    void orderLockSerializesAgainstAnExecutionStateChange() throws Exception {
        try (var pool = Executors.newFixedThreadPool(2)) {
            var locked = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var execution = pool.submit(() -> transaction.executeWithoutResult(status -> {
                jdbc.queryForMap("select id from orders where id=? for update", orderId);
                locked.countDown();
                await(release);
                jdbc.update("update orders set status='FILLED', filled_quantity=quantity where id=?", orderId);
            }));
            assertTrue(locked.await(5, TimeUnit.SECONDS));
            var requested = pool.submit(() -> service.request(userId, orderId, UUID.randomUUID()));
            release.countDown();
            execution.get(20, TimeUnit.SECONDS);
            assertEquals(RejectionReason.ORDER_FILLED, requested.get(20, TimeUnit.SECONDS).reason());
        }
    }

    @Test
    void rollbackAndDatabaseConstraintsProtectTheRequestHistory() {
        UUID cancellationId = UUID.randomUUID();
        transaction.executeWithoutResult(status -> {
            service.request(userId, orderId, cancellationId);
            status.setRollbackOnly();
        });
        assertEquals(0, count());
        assertQueue(0, 0);
        assertEquals(0, jdbc.queryForObject("select count(*) from outbox_publish_cursor where stream=?", Integer.class, TradingMessages.MATCHING_COMMANDS));
        service.request(userId, orderId, cancellationId);
        assertThrows(org.springframework.dao.DataIntegrityViolationException.class, () -> jdbc.update(
                "insert into order_cancellation(cancellation_id, order_id, user_id, symbol, status) values (?, ?, ?, 'BTC_USDT', 'REQUESTED')",
                UUID.randomUUID(), orderId, userId));
        assertThrows(org.springframework.dao.DataIntegrityViolationException.class, () -> jdbc.update(
                "insert into order_cancellation(cancellation_id, order_id, user_id, symbol, status) values (?, ?, ?, 'BTC_USDT', 'REJECTED')",
                UUID.randomUUID(), orderId, userId));
        assertThrows(org.springframework.dao.DataIntegrityViolationException.class, () -> jdbc.update("delete from orders where id=?", orderId));
        assertEquals(1, count());
    }

    @Test
    void outboxFailureRollsBackRequestSequenceAndCursor() {
        var before = state();
        UUID cancellationId = UUID.randomUUID();
        jdbc.execute("alter table outbox_event add constraint forced_cancel_failure check (event_type <> 'OrderCancellationRequested')");
        try {
            assertThrows(org.jooq.exception.IntegrityConstraintViolationException.class,
                    () -> service.request(userId, orderId, cancellationId));
            assertEquals(0, count());
            assertQueue(0, 0);
            assertEquals(0, jdbc.queryForObject("select count(*) from outbox_publish_cursor where stream=?",
                    Integer.class, TradingMessages.MATCHING_COMMANDS));
            assertEquals(before, state());
        } finally {
            jdbc.execute("alter table outbox_event drop constraint forced_cancel_failure");
        }
        service.request(userId, orderId, cancellationId);
        assertQueue(1, 1);
    }

    @Test
    void requestAndCommandRemainIdempotentAfterServiceRestart() {
        UUID cancellationId = UUID.randomUUID();
        var first = service.request(userId, orderId, cancellationId);
        var saved = command(cancellationId);
        var source = context.getBean(DataSource.class);
        context.close();
        context = new AnnotationConfigApplicationContext();
        context.registerBean(DataSource.class, () -> source);
        context.registerBean(DSLContext.class, () -> DSL.using(new TransactionAwareDataSourceProxy(source), SQLDialect.POSTGRES));
        context.register(Transactions.class, OrderCancellationRepository.class, OrderCancellationService.class,
                OrderCancellationOutboxWriter.class, OutboxRepository.class, OutboxPublishCursorRepository.class,
                OutboxWriter.class, OrderPlacedMessageCodec.class);
        context.refresh();
        service = context.getBean(OrderCancellationService.class);
        transaction = new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
        assertEquals(first, service.request(userId, orderId, cancellationId));
        assertEquals(saved, command(cancellationId));
        assertQueue(1, 1);
    }

    @Test
    void retriesCannotReplaceACommandWithConflictingContent() {
        UUID cancellationId = UUID.randomUUID();
        service.request(userId, orderId, cancellationId);
        jdbc.update("update outbox_event set payload_hash=? where correlation_id=?", "0".repeat(64), cancellationId);
        var saved = command(cancellationId);
        assertThrows(IllegalStateException.class, () -> service.request(userId, orderId, cancellationId));
        assertEquals(saved, command(cancellationId));
        assertQueue(1, 1);
    }

    @Test
    void preOutboxRequestsAreQueuedOnceOnPostRetryWithoutChangingTheirReceipt() {
        UUID cancellationId = UUID.randomUUID();
        jdbc.update("insert into order_cancellation(cancellation_id, order_id, user_id, symbol, status) values (?, ?, ?, 'BTC_USDT', 'REQUESTED')",
                cancellationId, orderId, userId);
        var receipt = service.find(userId, orderId, cancellationId);
        assertQueue(0, 0);
        assertEquals(receipt, service.request(userId, orderId, cancellationId));
        var saved = command(cancellationId);
        assertEquals(receipt, service.request(userId, orderId, cancellationId));
        assertEquals(saved, command(cancellationId));
        assertQueue(1, 1);
    }

    @Test
    void independentOrdersShareOneContiguousMarketSequenceUnderConcurrency() throws Exception {
        UUID other = order("NEW", "0");
        var results = concurrent(() -> service.request(userId, orderId, UUID.randomUUID()),
                () -> service.request(userId, other, UUID.randomUUID()));
        assertTrue(results.stream().allMatch(result -> result.status() == CancellationStatus.REQUESTED));
        assertQueue(2, 2);
        assertEquals(List.of(1L, 2L), jdbc.queryForList("select sequence from outbox_event order by sequence", Long.class));
    }

    @Test
    void cancellationsAndPlacementsAllocateTheSameMarketSequence() {
        var writer = context.getBean(OutboxWriter.class);
        var now = java.time.Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        var placed = com.tj.portfolioledger.model.Order.builder().id(orderId).userId(userId)
                .symbol("BTC_USDT").side(com.tj.common.enums.OrderSide.BUY).type(com.tj.common.enums.OrderType.LIMIT)
                .price(new java.math.BigDecimal("100")).quantity(java.math.BigDecimal.ONE).createdAt(now).build();
        transaction.executeWithoutResult(status -> writer.appendOrderPlaced(placed));
        UUID cancellationId = UUID.randomUUID();
        service.request(userId, orderId, cancellationId);
        transaction.executeWithoutResult(status -> writer.appendOrderPlaced(
                com.tj.portfolioledger.model.Order.builder().id(UUID.randomUUID()).userId(userId)
                        .symbol("BTC_USDT").side(com.tj.common.enums.OrderSide.BUY).type(com.tj.common.enums.OrderType.LIMIT)
                        .price(new java.math.BigDecimal("100")).quantity(java.math.BigDecimal.ONE).createdAt(now).build()));
        assertEquals(List.of("OrderPlaced", "OrderCancellationRequested", "OrderPlaced"),
                jdbc.queryForList("select event_type from outbox_event order by sequence", String.class));
        assertEquals(List.of(1L, 2L, 3L), jdbc.queryForList("select sequence from outbox_event order by sequence", Long.class));
        var saved = command(cancellationId);
        service.request(userId, orderId, cancellationId);
        assertEquals(saved, command(cancellationId));
        assertQueue(3, 3);
    }

    private Map<String, Object> command(UUID cancellationId) {
        return jdbc.queryForMap("select * from outbox_event where event_type='OrderCancellationRequested' and correlation_id=?", cancellationId);
    }

    private void assertQueue(int commands, long lastSequence) {
        assertEquals(commands, jdbc.queryForObject("select count(*) from outbox_event", Integer.class));
        assertEquals(lastSequence, jdbc.queryForObject("select coalesce(max(last_sequence), 0) from outbox_sequence where stream=? and aggregate_key='BTC_USDT'",
                Long.class, TradingMessages.MATCHING_COMMANDS));
    }

    private int attempt(CountDownLatch start, UUID targetOrder, UUID cancellationId) {
        await(start);
        try {
            service.request(userId, targetOrder, cancellationId);
            return 1;
        } catch (OrderCancellationException exception) {
            assertEquals(IDEMPOTENCY_CONFLICT, exception.getReason());
            return 0;
        }
    }

    private List<CancellationResponse> concurrent(java.util.concurrent.Callable<CancellationResponse> first,
                                                   java.util.concurrent.Callable<CancellationResponse> second) throws Exception {
        try (var pool = Executors.newFixedThreadPool(2)) {
            var start = new CountDownLatch(1);
            var a = pool.submit(() -> { await(start); return first.call(); });
            var b = pool.submit(() -> { await(start); return second.call(); });
            start.countDown();
            return List.of(a.get(20, TimeUnit.SECONDS), b.get(20, TimeUnit.SECONDS));
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(exception);
        }
    }

    private UUID order(String status, String filled) {
        UUID createdOrderId = UUID.randomUUID();
        jdbc.update("insert into orders(id, user_id, symbol, side, type, price, quantity, status, filled_quantity) values (?, ?, 'BTC_USDT', 'BUY', 'LIMIT', 100, 1, ?, ?::numeric)", createdOrderId, userId, status, filled);
        return createdOrderId;
    }

    private int count() {
        return jdbc.queryForObject("select count(*) from order_cancellation", Integer.class);
    }

    private List<List<Map<String, Object>>> state() {
        var result = new ArrayList<List<Map<String, Object>>>();
        for (String table : List.of("orders", "wallet_balances", "fund_reservation", "trades", "wallet_balance_outbox")) {
            result.add(jdbc.queryForList("select * from " + table));
        }
        return result;
    }

    private void reason(OrderCancellationException.Reason expected, Runnable action) {
        assertEquals(expected, assertThrows(OrderCancellationException.class, action::run).getReason());
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    static class Transactions {
        @Bean
        PlatformTransactionManager transactionManager(DataSource source) {
            var manager = new DataSourceTransactionManager(source);
            manager.setValidateExistingTransaction(true);
            return manager;
        }
    }
}
