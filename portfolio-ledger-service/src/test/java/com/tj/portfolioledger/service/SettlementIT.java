package com.tj.portfolioledger.service;

import com.tj.common.enums.OrderSide;
import com.tj.common.enums.OrderType;
import com.tj.common.event.MatchingResults;
import com.tj.common.event.TradingMessages;
import com.tj.messaging.MatchingResultIds;
import com.tj.messaging.MatchingResultMessageCodec;
import com.tj.portfolioledger.command.AcceptOrderCommand;
import com.tj.portfolioledger.command.WalletOperationCommands;
import com.tj.portfolioledger.enums.WalletOperationOutcome;
import com.tj.portfolioledger.exception.SettlementException;
import com.tj.portfolioledger.exception.MatchingResultInboxException;
import com.tj.portfolioledger.messaging.inbox.*;
import com.tj.portfolioledger.messaging.outbox.OrderPlacedMessageCodec;
import com.tj.portfolioledger.messaging.outbox.OutboxWriter;
import com.tj.portfolioledger.repository.*;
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
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.AcknowledgingMessageListener;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Path;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SettlementIT {

    private static final Path ROOT = Path.of(System.getProperty("project.root"));
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(System.getProperty("postgres.image"));
    private static final KafkaContainer KAFKA = new KafkaContainer(System.getProperty("kafka.image"))
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");
    private static final MatchingResultMessageCodec CODEC = new MatchingResultMessageCodec();
    private static AnnotationConfigApplicationContext context;
    private static DataSource source;
    private static JdbcTemplate jdbc;
    private static MatchingResultProcessor processor;
    private static SettlementService settlement;

    @BeforeAll
    static void start() throws Exception {
        String host = System.getenv("DOCKER_HOST");

        if (host != null && !host.isBlank()) {
            assertEquals(URI.create(host), DockerClientFactory.instance().getTransportConfig().getDockerHost());
        }

        DockerClientFactory.instance().client().pingCmd().exec();
        POSTGRES.start();
        KAFKA.start();

        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(MatchingResults.RESULTS, 3, (short) 1))).all().get(15, TimeUnit.SECONDS);
        }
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
        processor = context.getBean(MatchingResultProcessor.class);
        settlement = context.getBean(SettlementService.class);
    }

    @AfterAll
    static void stop() {
        if (context != null) {
            context.close();
        }

        KAFKA.stop();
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
                Map.of("tjtrade.trading.symbols", "BTC_USDT,ETH_USDT", "tjtrade.wallet.simulator-enabled", true)));
        result.registerBean(DataSource.class, () -> source);
        result.registerBean(ConsumerFactory.class, () -> new DefaultKafkaConsumerFactory<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10000, ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000)));
        result.register(MatchingResultInboxKafkaConfiguration.class);
        result.registerBean(DSLContext.class, () -> DSL.using(new TransactionAwareDataSourceProxy(source), SQLDialect.POSTGRES));
        result.register(Transactions.class, OrderRepository.class, FundReservationRepository.class, WalletBalanceRepository.class,
                ReserveFundsService.class, OutboxRepository.class, OutboxPublishCursorRepository.class,
                OrderPlacedMessageCodec.class, OutboxWriter.class, AcceptOrderService.class,
                MatchingResultInboxRepository.class, MatchingResultInboxService.class,
                SettlementRepository.class, SettlementService.class, MatchingResultProcessor.class,
                WalletOperationRepository.class, WalletOperationService.class);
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
    void partialBuyWithMultipleMakersRefundsPriceImprovementAndKeepsTheRemainder() {
        UUID seller = user("BTC", "1");
        UUID other = user("BTC", "0.5");
        UUID buyer = user("USDT", "1000");
        UUID first = order(seller, "BTC_USDT", OrderSide.SELL, "90", "1");
        UUID second = order(other, "BTC_USDT", OrderSide.SELL, "95", "0.5");
        apply(result(first, List.of()));
        apply(result(second, List.of()));
        UUID buy = order(buyer, "BTC_USDT", OrderSide.BUY, "100", "3");
        var event = result(buy, List.of(fill(buy, buy, first, "90", "1"), fill(buy, buy, second, "95", "0.5")));
        var totals = totals();
        apply(event);
        wallet(buyer, "USDT", "712.5", "150");
        wallet(buyer, "BTC", "1.5", "0");
        wallet(seller, "USDT", "90", "0");
        wallet(other, "USDT", "47.5", "0");
        assertEquals(totals, totals());
        orderState(buy, "PARTIALLY_FILLED", "1.5", "ACTIVE", "150");
        orderState(first, "FILLED", "1", "CONSUMED", "0");
        assertEquals(2, jdbc.queryForObject("select count(*) from trades", Integer.class));
        assertApplied(event);
        assertWalletEventsMatchCurrentBalances();
        var after = snapshot();
        apply(event);
        assertEquals(after, snapshot());
    }

    @Test
    void incomingSellUsesRestingBuyPriceAndLaterFillsExhaustBothReserves() {
        UUID buyer = user("USDT", "1000");
        UUID seller = user("BTC", "2");
        UUID buy = order(buyer, "BTC_USDT", OrderSide.BUY, "105", "2");
        apply(result(buy, List.of()));
        UUID sell = order(seller, "BTC_USDT", OrderSide.SELL, "100", "0.25");
        apply(result(sell, List.of(fill(sell, buy, sell, "105", "0.25"))));
        wallet(buyer, "USDT", "790", "183.75");
        wallet(seller, "USDT", "26.25", "0");
        orderState(sell, "FILLED", "0.25", "CONSUMED", "0");
        UUID rest = order(seller, "BTC_USDT", OrderSide.SELL, "100", "1.75");
        apply(result(rest, List.of(fill(rest, buy, rest, "105", "1.75"))));
        wallet(buyer, "USDT", "790", "0");
        wallet(buyer, "BTC", "2", "0");
        wallet(seller, "USDT", "210", "0");
        orderState(buy, "FILLED", "2", "CONSUMED", "0");
    }

    @Test
    void emptyBatchAdvancesApplicationWithoutChangingFinancialState() {
        UUID buy = order(user("USDT", "1000"), "BTC_USDT", OrderSide.BUY, "100", "1");
        var before = financialSnapshot();
        var event = result(buy, List.of());
        apply(event);
        assertApplied(event);
        assertEquals(before, financialSnapshot());
    }

    @Test
    void failureAtAppliedTransitionRollsBackNewInboxMoneyTradesWalletsAndEvents() {
        var event = pair();
        var before = snapshot();
        var listener = new LedgerMatchingResultKafkaListener(processor);
        var record = record(event);
        var acknowledgment = mock(Acknowledgment.class);
        jdbc.execute("alter table ledger_matching_inbox add constraint forced_settlement_failure check (event_id <> '" + event.eventId() + "' or status <> 'APPLIED')");

        try {
            assertThrows(RuntimeException.class, () -> listener.handle(record, acknowledgment));
            verifyNoInteractions(acknowledgment);
            assertEquals(before, snapshot());
        } finally {
            jdbc.execute("alter table ledger_matching_inbox drop constraint forced_settlement_failure");
        }

        listener.handle(record, () -> {
            assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
            assertApplied(event);
            assertEquals(1, jdbc.queryForObject("select count(*) from trades", Integer.class));
        });
    }

    @Test
    void balanceOutboxFailureRollsBackTheEntireSettlement() {
        var event = pair();
        UUID buyer = event.payload().fills().getFirst().buyerUserId();
        var before = snapshot();
        jdbc.execute("alter table wallet_balance_outbox add constraint forced_balance_event_failure check (user_id <> '" + buyer + "' or currency <> 'USDT' or wallet_version < 2)");

        try {
            assertThrows(RuntimeException.class, () -> apply(event));
            assertEquals(before, snapshot());
        } finally {
            jdbc.execute("alter table wallet_balance_outbox drop constraint forced_balance_event_failure");
        }

        apply(event);
        assertApplied(event);
    }

    @Test
    void pendingBacklogIsDrainedInOrderAndSurvivesAWorkerRestart() {
        UUID seller = user("BTC", "1");
        UUID buyer = user("USDT", "1000");
        UUID sell = order(seller, "BTC_USDT", OrderSide.SELL, "90", "1");
        UUID buy = order(buyer, "BTC_USDT", OrderSide.BUY, "100", "1");
        var first = result(sell, List.of());
        var second = result(buy, List.of(fill(buy, buy, sell, "90", "1")));
        var receiver = context.getBean(MatchingResultInboxService.class);
        receiver.receive("BTC_USDT", CODEC.encode(first));
        receiver.receive("BTC_USDT", CODEC.encode(second));
        UUID third = order(buyer, "BTC_USDT", OrderSide.BUY, "100", "1");
        var thirdEvent = result(third, List.of());
        var before = snapshot();
        assertThrows(SettlementException.class, () -> apply(thirdEvent));
        assertEquals(before, snapshot());
        assertTrue(settlement.applyNext("BTC_USDT"));

        try (var restarted = newContext()) {
            assertTrue(restarted.getBean(SettlementService.class).applyNext("BTC_USDT"));
            assertFalse(restarted.getBean(SettlementService.class).applyNext("BTC_USDT"));
        }

        apply(thirdEvent);
        assertApplied(second);
        assertApplied(thirdEvent);
        wallet(buyer, "USDT", "810", "100");
    }

    @Test
    void concurrentDuplicateAndConflictingReplayCannotApplyTwice() throws Exception {
        var event = pair();
        var start = new CountDownLatch(1);

        try (var executor = Executors.newFixedThreadPool(2)) {
            var first = executor.submit(() -> { start.await(); apply(event); return true; });
            var second = executor.submit(() -> { start.await(); apply(event); return true; });
            start.countDown();
            assertTrue(first.get(15, TimeUnit.SECONDS));
            assertTrue(second.get(15, TimeUnit.SECONDS));
        }

        assertEquals(1, jdbc.queryForObject("select count(*) from trades", Integer.class));
        var before = snapshot();
        assertThrows(com.tj.portfolioledger.exception.MatchingResultInboxException.class,
                () -> apply(CODEC.envelope(event.payload(), event.occurredAt().plusSeconds(1))));
        assertEquals(before, snapshot());
    }

    @Test
    void corruptedReservationAndLockedBalanceAreRejectedWithoutRepairingData() {
        var event = pair();
        UUID buy = event.payload().orderId();

        for (String corruption : List.of("amount = amount + 1", "remaining_amount = remaining_amount - 1", "asset = 'BTC'")) {
            var reserve = jdbc.queryForMap("select amount, remaining_amount, asset from fund_reservation where order_id = ?", buy);
            jdbc.update("update fund_reservation set " + corruption + " where order_id = ?", buy);
            var before = snapshot();
            assertThrows(SettlementException.class, () -> apply(event));
            assertEquals(before, snapshot());
            jdbc.update("update fund_reservation set amount = ?, remaining_amount = ?, asset = ? where order_id = ?",
                    reserve.get("amount"), reserve.get("remaining_amount"), reserve.get("asset"), buy);
        }

        UUID buyer = event.payload().fills().getFirst().buyerUserId();
        jdbc.update("update wallet_balances set locked = locked + 1 where user_id = ? and currency = 'USDT'", buyer);
        var before = snapshot();
        assertThrows(SettlementException.class, () -> apply(event));
        assertEquals(before, snapshot());
    }

    @Test
    void unknownMakerOverfillWrongMakerPriceAndCounterpartyAreRejected() {
        var event = pair();
        var fill = event.payload().fills().getFirst();
        UUID missing = UUID.randomUUID();
        var invalid = List.of(
                new MatchingResults.Fill(MatchingResultIds.tradeId(event.payload().commandEventId(), missing),
                        fill.buyOrderId(), missing, fill.buyerUserId(), fill.sellerUserId(), fill.price(), fill.quantity(), fill.executedAt()),
                new MatchingResults.Fill(fill.tradeId(), fill.buyOrderId(), fill.sellOrderId(), fill.buyerUserId(),
                        fill.sellerUserId(), new BigDecimal("95"), fill.quantity(), fill.executedAt()),
                new MatchingResults.Fill(fill.tradeId(), fill.buyOrderId(), fill.sellOrderId(), fill.buyerUserId(),
                        UUID.randomUUID(), fill.price(), fill.quantity(), fill.executedAt()),
                new MatchingResults.Fill(fill.tradeId(), fill.buyOrderId(), fill.sellOrderId(), fill.buyerUserId(),
                        fill.sellerUserId(), fill.price(), new BigDecimal("1.5"), fill.executedAt()));

        for (var bad : invalid) {
            var batch = new MatchingResults.Batch(event.eventId(), event.payload().commandEventId(), event.payload().orderId(),
                    "BTC_USDT", event.sequence(), new BigDecimal("3").subtract(bad.quantity()), List.of(bad));
            var before = snapshot();
            assertThrows(RuntimeException.class, () -> apply(CODEC.envelope(batch, event.occurredAt())));
            assertEquals(before, snapshot());
        }
    }

    @Test
    void receiverOverflowAndTradeIdCollisionRollBackAllEffects() {
        var event = pair();
        UUID seller = event.payload().fills().getFirst().sellerUserId();
        jdbc.update("insert into wallet_balances (user_id, currency, available) values (?, 'USDT', 99999999999999999999.5)", seller);
        var before = snapshot();
        assertThrows(SettlementException.class, () -> apply(event));
        assertEquals(before, snapshot());
        jdbc.update("update wallet_balances set available = 0 where user_id = ? and currency = 'USDT'", seller);
        UUID unrelatedBuy = order(user("USDT", "1000"), "BTC_USDT", OrderSide.BUY, "100", "1");
        UUID unrelatedSell = order(user("BTC", "1"), "BTC_USDT", OrderSide.SELL, "90", "1");
        jdbc.update("insert into trades (id, buy_order_id, sell_order_id, symbol, price, quantity) values (?, ?, ?, 'BTC_USDT', 90, 0.1)",
                event.payload().fills().getFirst().tradeId(), unrelatedBuy, unrelatedSell);
        before = snapshot();
        assertThrows(RuntimeException.class, () -> apply(event));
        assertEquals(before, snapshot());
    }

    @Test
    void sameOwnerTradesAggregateWalletLegsAndConserveBothAssets() {
        UUID user = user("USDT", "1000");
        jdbc.update("insert into wallet_balances (user_id, currency, available) values (?, 'BTC', 1)", user);
        UUID sell = order(user, "BTC_USDT", OrderSide.SELL, "90", "1");
        apply(result(sell, List.of()));
        UUID buy = order(user, "BTC_USDT", OrderSide.BUY, "100", "1");
        var totals = totals();
        apply(result(buy, List.of(fill(buy, buy, sell, "90", "1"))));
        wallet(user, "USDT", "1000", "0");
        wallet(user, "BTC", "1", "0");
        assertEquals(totals, totals());
        orderState(buy, "FILLED", "1", "CONSUMED", "0");
        orderState(sell, "FILLED", "1", "CONSUMED", "0");
    }

    @Test
    void concurrentWithdrawalSpendsOnlyAvailableWhileSettlementUsesTheReserve() throws Exception {
        var event = pair();
        UUID buyer = event.payload().fills().getFirst().buyerUserId();
        UUID wallet = jdbc.queryForObject("select id from wallet_balances where user_id = ? and currency = 'USDT'", UUID.class, buyer);
        var start = new CountDownLatch(1);

        try (var executor = Executors.newFixedThreadPool(2)) {
            var applied = executor.submit(() -> { start.await(); apply(event); return true; });
            var withdrawal = executor.submit(() -> {
                start.await();
                return context.getBean(WalletOperationService.class).withdraw(new WalletOperationCommands.WithdrawFundsCommand(
                        UUID.randomUUID(), wallet, new BigDecimal("700"), buyer));
            });
            start.countDown();
            assertTrue(applied.get(15, TimeUnit.SECONDS));
            assertEquals(WalletOperationOutcome.APPLIED, withdrawal.get(15, TimeUnit.SECONDS).outcome());
        }

        wallet(buyer, "USDT", "10", "200");
    }

    @Test
    void parallelMarketsSerializeSharedWalletsWithoutLosingCredits() throws Exception {
        UUID buyer = user("USDT", "3000");
        UUID seller = user("BTC", "1");
        jdbc.update("insert into wallet_balances (user_id, currency, available) values (?, 'ETH', 1)", seller);
        UUID btc = order(seller, "BTC_USDT", OrderSide.SELL, "90", "1");
        UUID eth = order(seller, "ETH_USDT", OrderSide.SELL, "180", "1");
        apply(result(btc, List.of()));
        apply(result(eth, List.of()));
        UUID buyBtc = order(buyer, "BTC_USDT", OrderSide.BUY, "100", "1");
        UUID buyEth = order(buyer, "ETH_USDT", OrderSide.BUY, "200", "1");
        var first = result(buyBtc, List.of(fill(buyBtc, buyBtc, btc, "90", "1")));
        var second = result(buyEth, List.of(fill(buyEth, buyEth, eth, "180", "1")));
        var start = new CountDownLatch(1);

        try (var executor = Executors.newFixedThreadPool(2)) {
            var a = executor.submit(() -> { start.await(); apply(first); return true; });
            var b = executor.submit(() -> { start.await(); apply(second); return true; });
            start.countDown();
            assertTrue(a.get(15, TimeUnit.SECONDS));
            assertTrue(b.get(15, TimeUnit.SECONDS));
        }

        wallet(buyer, "USDT", "2730", "0");
        wallet(seller, "USDT", "270", "0");
        wallet(buyer, "BTC", "1", "0");
        wallet(buyer, "ETH", "1", "0");
    }

    @Test
    @SuppressWarnings("unchecked")
    void realKafkaUsesReadCommittedReplaysLostAckAndDoesNotCommitAConflict() throws Exception {
        var event = pair();
        String json = CODEC.encode(event);
        Map<String, Object> config = Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10000, ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3000);
        var factory = (ConcurrentKafkaListenerContainerFactory<String, String>) context.getBean("ledgerMatchingResultContainerFactory");
        var listener = new LedgerMatchingResultKafkaListener(processor);
        var received = new CountDownLatch(1);
        var first = factory.createContainer(MatchingResults.RESULTS);
        first.setupMessageListener((AcknowledgingMessageListener<String, String>) (record, ack) -> listener.handle(record, () -> received.countDown()));
        var producerConfig = new java.util.HashMap<String, Object>(config);
        producerConfig.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "ledger-inbox-test-" + UUID.randomUUID());
        producerConfig.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 15000L);

        try (var producer = new KafkaProducer<String, String>(producerConfig, new StringSerializer(), new StringSerializer())) {
            producer.initTransactions();
            producer.beginTransaction();
            producer.send(new ProducerRecord<>(MatchingResults.RESULTS, "BTC_USDT",
                    CODEC.encode(CODEC.envelope(event.payload(), event.occurredAt().plusSeconds(9))))).get(5, TimeUnit.SECONDS);
            producer.abortTransaction();
            first.start();

            try {
                producer.beginTransaction();
                var metadata = producer.send(new ProducerRecord<>(MatchingResults.RESULTS, "BTC_USDT", json)).get(5, TimeUnit.SECONDS);
                producer.commitTransaction();
                assertTrue(received.await(15, TimeUnit.SECONDS));
                assertEquals(CODEC.payloadHash(json), jdbc.queryForObject("select payload_hash from ledger_matching_inbox where event_id = ?", String.class, event.eventId()));
                assertApplied(event);
                assertEquals(1, jdbc.queryForObject("select count(*) from trades", Integer.class));
                assertCommittedBefore(new TopicPartition(metadata.topic(), metadata.partition()), metadata.offset());
            } finally {
                first.stop();
            }

            var replayed = new CountDownLatch(1);
            var conflict = new CountDownLatch(1);
            var second = factory.createContainer(MatchingResults.RESULTS);
            second.setupMessageListener((AcknowledgingMessageListener<String, String>) (record, ack) -> {
                try {
                    listener.handle(record, () -> { ack.acknowledge(); replayed.countDown(); });
                } catch (MatchingResultInboxException failure) {
                    conflict.countDown();
                    throw failure;
                }
            });
            second.start();

            try {
                assertTrue(replayed.await(15, TimeUnit.SECONDS));
                assertApplied(event);
                assertEquals(1, jdbc.queryForObject("select count(*) from trades", Integer.class));
                var receipt = snapshot();
                producer.beginTransaction();
                var metadata = producer.send(new ProducerRecord<>(MatchingResults.RESULTS, "BTC_USDT",
                        CODEC.encode(CODEC.envelope(event.payload(), event.occurredAt().plusSeconds(1))))).get(5, TimeUnit.SECONDS);
                producer.commitTransaction();
                assertTrue(conflict.await(15, TimeUnit.SECONDS));
                assertCommittedBefore(new TopicPartition(metadata.topic(), metadata.partition()), metadata.offset());
                assertEquals(receipt, snapshot());
            } finally {
                second.stop();
            }
        }
    }

    private static void assertCommittedBefore(TopicPartition partition, long offset) throws Exception {
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            var committed = admin.listConsumerGroupOffsets(MatchingResultInbox.CONSUMER).partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS).get(partition);
            assertTrue(committed == null || committed.offset() <= offset, "Unacknowledged record must not be committed");
        }
    }

    @Test
    void smallestTickAndLotSettleExactlyOneQuoteWalletUnit() {
        UUID seller = user("BTC", "0.000001");
        UUID buyer = user("USDT", "1");
        UUID sell = order(seller, "BTC_USDT", OrderSide.SELL, "0.01", "0.000001");
        apply(result(sell, List.of()));
        UUID buy = order(buyer, "BTC_USDT", OrderSide.BUY, "0.01", "0.000001");
        apply(result(buy, List.of(fill(buy, buy, sell, "0.01", "0.000001"))));
        wallet(buyer, "USDT", "0.99999999", "0");
        wallet(seller, "USDT", "0.00000001", "0");
        wallet(buyer, "BTC", "0.000001", "0");
    }

    @Test
    void anAcceptedTradeStillSettlesAfterTheParticipantsProfilesAreClosed() {
        var event = pair();
        jdbc.update("update users set status = 'DELETED'");
        apply(event);
        assertApplied(event);
        assertEquals(1, jdbc.queryForObject("select count(*) from trades", Integer.class));
    }

    private static TradingMessages.Envelope<MatchingResults.Batch> pair() {
        UUID sell = order(user("BTC", "1"), "BTC_USDT", OrderSide.SELL, "90", "1");
        apply(result(sell, List.of()));
        UUID buy = order(user("USDT", "1000"), "BTC_USDT", OrderSide.BUY, "100", "3");

        return result(buy, List.of(fill(buy, buy, sell, "90", "1")));
    }

    private static UUID user(String asset, String amount) {
        UUID userId = UUID.randomUUID();
        jdbc.update("insert into users (id, email, password_hash) values (?, ?, 'fixture')", userId, userId + "@settlement.test");
        jdbc.update("insert into wallet_balances (user_id, currency, available) values (?, ?, ?)", userId, asset, new BigDecimal(amount));

        return userId;
    }

    private static UUID order(UUID userId, String symbol, OrderSide side, String price, String quantity) {
        UUID orderId = UUID.randomUUID();
        context.getBean(AcceptOrderService.class).acceptOrder(new AcceptOrderCommand(orderId, userId, symbol, side,
                OrderType.LIMIT, new BigDecimal(price), new BigDecimal(quantity)));

        return orderId;
    }

    private static MatchingResults.Fill fill(UUID incoming, UUID buy, UUID sell, String price, String quantity) {
        UUID command = jdbc.queryForObject("select event_id from outbox_event where correlation_id = ?", UUID.class, incoming);
        UUID buyer = jdbc.queryForObject("select user_id from orders where id = ?", UUID.class, buy);
        UUID seller = jdbc.queryForObject("select user_id from orders where id = ?", UUID.class, sell);

        return new MatchingResults.Fill(MatchingResultIds.tradeId(command, incoming.equals(buy) ? sell : buy),
                buy, sell, buyer, seller, new BigDecimal(price), new BigDecimal(quantity), Instant.parse("2026-12-08T12:00:00Z"));
    }

    private static TradingMessages.Envelope<MatchingResults.Batch> result(UUID incoming, List<MatchingResults.Fill> fills) {
        var row = jdbc.queryForMap("select event_id, aggregate_key, sequence from outbox_event where correlation_id = ?", incoming);
        UUID command = (UUID) row.get("event_id");
        BigDecimal quantity = jdbc.queryForObject("select quantity from orders where id = ?", BigDecimal.class, incoming);
        BigDecimal filled = fills.stream().map(MatchingResults.Fill::quantity).reduce(BigDecimal.ZERO, BigDecimal::add);
        var batch = new MatchingResults.Batch(MatchingResultIds.eventId(command), command, incoming,
                (String) row.get("aggregate_key"), ((Number) row.get("sequence")).longValue(), quantity.subtract(filled), fills);

        return CODEC.envelope(batch, Instant.parse("2026-12-08T12:00:01Z"));
    }

    private static void apply(TradingMessages.Envelope<MatchingResults.Batch> event) {
        processor.process(event.aggregateKey(), CODEC.encode(event));
    }

    private static org.apache.kafka.clients.consumer.ConsumerRecord<String, String> record(TradingMessages.Envelope<MatchingResults.Batch> event) {
        return new org.apache.kafka.clients.consumer.ConsumerRecord<>(MatchingResults.RESULTS, 0, 0L, event.aggregateKey(), CODEC.encode(event));
    }

    private static void wallet(UUID userId, String asset, String available, String locked) {
        var row = jdbc.queryForMap("select available, locked from wallet_balances where user_id = ? and currency = ?", userId, asset);
        assertEquals(0, new BigDecimal(available).compareTo((BigDecimal) row.get("available")));
        assertEquals(0, new BigDecimal(locked).compareTo((BigDecimal) row.get("locked")));
    }

    private static void orderState(UUID orderId, String status, String filled, String reservation, String remaining) {
        var row = jdbc.queryForMap("select o.status, o.filled_quantity, r.status as reservation, r.remaining_amount from orders o join fund_reservation r on r.order_id = o.id where o.id = ?", orderId);
        assertEquals(status, row.get("status"));
        assertEquals(reservation, row.get("reservation"));
        assertEquals(0, new BigDecimal(filled).compareTo((BigDecimal) row.get("filled_quantity")));
        assertEquals(0, new BigDecimal(remaining).compareTo((BigDecimal) row.get("remaining_amount")));
    }

    private static void assertApplied(TradingMessages.Envelope<MatchingResults.Batch> event) {
        var row = jdbc.queryForMap("select status, applied_at from ledger_matching_inbox where event_id = ?", event.eventId());
        assertEquals("APPLIED", row.get("status"));
        assertNotNull(row.get("applied_at"));
        assertTrue(jdbc.queryForObject("select last_applied_sequence from ledger_matching_inbox_cursor where symbol = ?", Long.class, event.aggregateKey()) >= event.sequence());
    }

    private static List<?> totals() {
        return jdbc.queryForList("select currency, sum(available + locked) as total from wallet_balances group by currency order by currency");
    }

    private static List<?> financialSnapshot() {
        return List.of(jdbc.queryForList("select * from wallet_balances order by id"), jdbc.queryForList("select * from orders order by id"),
                jdbc.queryForList("select * from fund_reservation order by order_id"), jdbc.queryForList("select * from trades order by id"),
                jdbc.queryForList("select * from wallet_balance_outbox order by event_id"));
    }

    private static List<?> snapshot() {
        return List.of(financialSnapshot(), jdbc.queryForList("select * from ledger_matching_inbox order by sequence"),
                jdbc.queryForList("select * from ledger_matching_inbox_cursor order by symbol"));
    }

    private static void assertWalletEventsMatchCurrentBalances() {
        assertEquals(0, jdbc.queryForObject("""
                select count(*) from wallet_balances w left join wallet_balance_outbox e
                  on e.wallet_id = w.id and e.wallet_version = w.wallet_version
                where e.event_id is null or e.available <> w.available or e.locked <> w.locked
                """, Integer.class));
        assertEquals(0, jdbc.queryForObject("select count(*) from trades where source_event_id is null or source_consumer is null", Integer.class));
    }
}
