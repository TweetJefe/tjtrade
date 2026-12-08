package com.tj.portfolioledger.messaging.inbox;

import com.tj.common.enums.OrderSide;
import com.tj.common.enums.OrderType;
import com.tj.common.event.MatchingResults;
import com.tj.common.event.TradingMessages;
import com.tj.messaging.MatchingResultIds;
import com.tj.messaging.MatchingResultMessageCodec;
import com.tj.portfolioledger.command.AcceptOrderCommand;
import com.tj.portfolioledger.exception.MatchingResultInboxException;
import com.tj.portfolioledger.messaging.outbox.OrderPlacedMessageCodec;
import com.tj.portfolioledger.messaging.outbox.OutboxWriter;
import com.tj.portfolioledger.repository.*;
import com.tj.portfolioledger.service.AcceptOrderService;
import com.tj.portfolioledger.service.ReserveFundsService;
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
import org.springframework.core.convert.support.DefaultConversionService;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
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
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static com.tj.portfolioledger.exception.MatchingResultInboxException.Reason.*;
import static org.junit.jupiter.api.Assertions.*;

class MatchingResultInboxIT {

    private static final Path ROOT = Path.of(System.getProperty("project.root"));
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(System.getProperty("postgres.image"));
    private static final MatchingResultMessageCodec CODEC = new MatchingResultMessageCodec();
    private static final String SYMBOL = "BTC_USDT";
    private static AnnotationConfigApplicationContext context;
    private static DataSource source;
    private static JdbcTemplate jdbc;
    private static MatchingResultInboxService inbox;

    @BeforeAll
    static void start() throws Exception {
        String host = System.getenv("DOCKER_HOST");

        if (host != null && !host.isBlank()) {
            assertEquals(URI.create(host), DockerClientFactory.instance().getTransportConfig().getDockerHost());
        }

        DockerClientFactory.instance().client().pingCmd().exec();
        POSTGRES.start();
        var database = new PGSimpleDataSource();
        database.setUrl(POSTGRES.getJdbcUrl());
        database.setUser(POSTGRES.getUsername());
        database.setPassword(POSTGRES.getPassword());
        database.setOptions("-c statement_timeout=15000 -c lock_timeout=12000");
        source = database;
        jdbc = new JdbcTemplate(source);

        for (String module : List.of("user-service", "portfolio-ledger-service")) {
            try (var connection = source.getConnection();
                 var resources = new DirectoryResourceAccessor(ROOT.resolve(module).resolve("src/main/resources"))) {
                var db = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));

                try (var migration = new Liquibase("db/changelog/db.changelog-master.xml", resources, db)) {
                    migration.update(new Contexts(), new LabelExpression());
                    migration.validate();
                }
            }
        }

        context = newContext();
        inbox = context.getBean(MatchingResultInboxService.class);
    }

    @AfterAll
    static void stop() {
        if (context != null) {
            context.close();
        }

        POSTGRES.stop();
    }

    @BeforeEach
    void resetDisposableDatabase() {
        jdbc.execute("truncate users, outbox_event, outbox_sequence, outbox_publish_cursor, ledger_matching_inbox_cursor cascade");
    }

    private static AnnotationConfigApplicationContext newContext() {
        var result = new AnnotationConfigApplicationContext();
        result.getBeanFactory().setConversionService(DefaultConversionService.getSharedInstance());
        result.getEnvironment().getPropertySources().addFirst(new MapPropertySource("trading",
                Map.of("tjtrade.trading.symbols", "BTC_USDT,ETH_USDT")));
        result.registerBean(DataSource.class, () -> source);
        result.registerBean(DSLContext.class, () -> DSL.using(new TransactionAwareDataSourceProxy(source), SQLDialect.POSTGRES));
        result.register(Transactions.class, OrderRepository.class, FundReservationRepository.class, WalletBalanceRepository.class,
                ReserveFundsService.class, OutboxRepository.class, OutboxPublishCursorRepository.class,
                OrderPlacedMessageCodec.class, OutboxWriter.class, AcceptOrderService.class,
                MatchingResultInboxRepository.class, MatchingResultInboxService.class);
        result.refresh();

        return result;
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
    void canonicalReplayPreservesReceiptAndMoneyWithoutClaimingSettlement() {
        var event = event(true);
        var before = money();
        assertEquals(MatchingResultInbox.Outcome.RECEIVED, receive(event).outcome());
        var receipt = jdbc.queryForMap("select * from ledger_matching_inbox");
        String equivalent = CODEC.encode(event).replace("\"price\":90", "\"price\":90.00")
                .replace("\"quantity\":0.4", "\"quantity\":0.400000");
        assertEquals(MatchingResultInbox.Outcome.ALREADY_RECEIVED, inbox.receive(SYMBOL, equivalent).outcome());
        assertEquals(receipt, jdbc.queryForMap("select * from ledger_matching_inbox"));
        assertEquals("RECEIVED", receipt.get("status"));
        assertNull(receipt.get("applied_at"));
        assertEquals(before, money());
        assertEquals(1L, position());
    }

    @Test
    void changedDuplicateAndCrossMarketReuseAreConflictsWithoutEffects() {
        var event = event(false);
        receive(event);
        var before = money();
        var changed = CODEC.envelope(event.payload(), event.occurredAt().plusSeconds(1));
        reason(EVENT_CONFLICT, () -> receive(changed));
        var batch = event.payload();
        var otherMarket = new MatchingResults.Batch(batch.eventId(), batch.commandEventId(), batch.orderId(),
                "ETH_USDT", batch.sequence(), batch.remainingQuantity(), batch.fills());
        reason(EVENT_CONFLICT, () -> inbox.receive("ETH_USDT", CODEC.encode(CODEC.envelope(otherMarket, event.occurredAt()))));
        assertEquals(before, money());
        assertEquals(1, count());
        assertEquals(1, jdbc.queryForObject("select count(*) from ledger_matching_inbox_cursor", Integer.class));
    }

    @Test
    void sequenceGapRollsBackAndAnOlderDuplicateNeverRewindsTheCursor() {
        var first = event(false);
        var second = event(false);
        reason(SEQUENCE_GAP, () -> receive(second));
        assertEquals(0, count());
        assertEquals(0, jdbc.queryForObject("select count(*) from ledger_matching_inbox_cursor", Integer.class));
        receive(first);
        receive(second);
        assertEquals(MatchingResultInbox.Outcome.ALREADY_RECEIVED, receive(first).outcome());
        assertEquals(2L, position());
        assertEquals(2, count());
    }

    @Test
    void unknownCommandQuantityOwnerAndLimitMismatchesAreRejected() {
        var event = event(true);
        var batch = event.payload();
        UUID unknown = UUID.randomUUID();
        var unknownBatch = new MatchingResults.Batch(MatchingResultIds.eventId(unknown), unknown, batch.orderId(),
                SYMBOL, 1, BigDecimal.ONE, List.of());
        reason(UNKNOWN_COMMAND, () -> receive(CODEC.envelope(unknownBatch, event.occurredAt())));
        var wrongQuantity = new MatchingResults.Batch(batch.eventId(), batch.commandEventId(), batch.orderId(),
                SYMBOL, 1, BigDecimal.ONE, batch.fills());
        reason(INCONSISTENT_COMMAND, () -> receive(CODEC.envelope(wrongQuantity, event.occurredAt())));
        var fill = batch.fills().getFirst();

        for (var invalid : List.of(
                new MatchingResults.Fill(fill.tradeId(), fill.buyOrderId(), fill.sellOrderId(), UUID.randomUUID(),
                        fill.sellerUserId(), fill.price(), fill.quantity(), fill.executedAt()),
                new MatchingResults.Fill(fill.tradeId(), fill.buyOrderId(), fill.sellOrderId(), fill.buyerUserId(),
                        fill.sellerUserId(), new BigDecimal("101"), fill.quantity(), fill.executedAt()))) {
            var bad = new MatchingResults.Batch(batch.eventId(), batch.commandEventId(), batch.orderId(),
                    SYMBOL, 1, batch.remainingQuantity(), List.of(invalid));
            reason(INCONSISTENT_COMMAND, () -> receive(CODEC.envelope(bad, event.occurredAt())));
        }

        assertEquals(0, count());
    }

    @Test
    void concurrentDuplicateHasOneDurableEffect() throws Exception {
        var event = event(true);
        var before = money();
        var start = new CountDownLatch(1);

        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> { start.await(); return receive(event).outcome(); });
            var second = executor.submit(() -> { start.await(); return receive(event).outcome(); });
            start.countDown();
            assertEquals(java.util.Set.of(MatchingResultInbox.Outcome.RECEIVED, MatchingResultInbox.Outcome.ALREADY_RECEIVED),
                    java.util.Set.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)));
        }

        assertEquals(1, count());
        assertEquals(1L, position());
        assertEquals(before, money());
    }

    @Test
    void restartAndAppliedReplayPreserveTheSavedReceipt() {
        var event = event(false);
        receive(event);

        try (var restarted = newContext()) {
            assertEquals(MatchingResultInbox.Outcome.ALREADY_RECEIVED,
                    restarted.getBean(MatchingResultInboxService.class).receive(SYMBOL, CODEC.encode(event)).outcome());
        }

        // Seed a completed empty result for receiver-only replay; financial application is covered in SettlementIT.
        jdbc.update("update ledger_matching_inbox set status = 'APPLIED', applied_at = current_timestamp");
        jdbc.update("update ledger_matching_inbox_cursor set last_applied_sequence = 1");
        var receipt = jdbc.queryForMap("select * from ledger_matching_inbox");
        var before = money();
        assertEquals(MatchingResultInbox.Outcome.ALREADY_APPLIED, receive(event).outcome());
        assertEquals(receipt, jdbc.queryForMap("select * from ledger_matching_inbox"));
        assertEquals(before, money());
    }

    @Test
    void corruptStoredReceiptFailsClosed() {
        var event = event(false);
        receive(event);
        jdbc.update("update ledger_matching_inbox set payload_hash = ?", "0".repeat(64));
        reason(INCONSISTENT_RECEIPT, () -> receive(event));
        assertEquals(1, count());
        assertEquals(1L, position());
    }

    private static TradingMessages.Envelope<MatchingResults.Batch> event(boolean partialFill) {
        UUID userId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        jdbc.update("insert into users (id, email, password_hash) values (?, ?, 'fixture')", userId, userId + "@inbox.test");
        jdbc.update("insert into wallet_balances (user_id, currency, available) values (?, 'USDT', 1000)", userId);
        context.getBean(AcceptOrderService.class).acceptOrder(new AcceptOrderCommand(orderId, userId, SYMBOL,
                OrderSide.BUY, OrderType.LIMIT, new BigDecimal("100"), BigDecimal.ONE));
        var commandEventId = jdbc.queryForObject("select event_id from outbox_event where correlation_id = ?", UUID.class, orderId);
        long sequence = jdbc.queryForObject("select sequence from outbox_event where correlation_id = ?", Long.class, orderId);
        UUID maker = UUID.randomUUID();
        var fills = partialFill ? List.of(new MatchingResults.Fill(MatchingResultIds.tradeId(commandEventId, maker),
                orderId, maker, userId, UUID.randomUUID(), new BigDecimal("90"), new BigDecimal("0.4"), Instant.parse("2026-12-08T12:00:00Z"))) : List.<MatchingResults.Fill>of();
        var batch = new MatchingResults.Batch(MatchingResultIds.eventId(commandEventId), commandEventId,
                orderId, SYMBOL, sequence, partialFill ? new BigDecimal("0.6") : BigDecimal.ONE, fills);

        return CODEC.envelope(batch, Instant.parse("2026-12-08T12:00:01Z"));
    }

    private static MatchingResultInbox.Result receive(TradingMessages.Envelope<MatchingResults.Batch> event) {
        return inbox.receive(event.aggregateKey(), CODEC.encode(event));
    }

    private static void reason(MatchingResultInboxException.Reason expected, org.junit.jupiter.api.function.Executable action) {
        assertEquals(expected, assertThrows(MatchingResultInboxException.class, action).getReason());
    }

    private static int count() {
        return jdbc.queryForObject("select count(*) from ledger_matching_inbox", Integer.class);
    }

    private static long position() {
        return jdbc.queryForObject("select last_received_sequence from ledger_matching_inbox_cursor where symbol = ?", Long.class, SYMBOL);
    }

    private static List<?> money() {
        return List.of(jdbc.queryForList("select * from wallet_balances order by id"),
                jdbc.queryForList("select * from fund_reservation order by order_id"),
                jdbc.queryForList("select * from orders order by id"), jdbc.queryForList("select * from trades order by id"),
                jdbc.queryForList("select * from wallet_balance_outbox order by event_id"));
    }
}
