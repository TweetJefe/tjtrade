package com.tj.portfolioledger.service;

import com.tj.portfolioledger.exception.WalletException;
import com.tj.portfolioledger.command.WalletOperationCommands.DepositFundsCommand;
import com.tj.portfolioledger.command.WalletOperationCommands.WithdrawFundsCommand;
import com.tj.portfolioledger.command.ReserveFundsCommand;
import com.tj.portfolioledger.enums.WalletOperationOutcome;
import com.tj.portfolioledger.exception.WalletOperationException;
import com.tj.portfolioledger.repository.WalletOperationRepository;
import com.tj.portfolioledger.repository.FundReservationRepository;
import com.tj.portfolioledger.grpc.WalletUserClient;
import com.tj.portfolioledger.repository.WalletBalanceRepository;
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
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class WalletOperationIT {

    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(System.getProperty("postgres.image"));
    private static AnnotationConfigApplicationContext context;
    private static JdbcTemplate jdbc;
    private static WalletService service;
    private static WalletUserClient identity;
    private static WalletOperationService operations;
    private static ReserveFundsService reservations;

    @BeforeAll
    static void start() throws Exception {
        String host = System.getenv("DOCKER_HOST");

        if (host != null && !host.isBlank()) {
            assertEquals(URI.create(host), DockerClientFactory.instance().getTransportConfig().getDockerHost());
        }

        DockerClientFactory.instance().client().pingCmd().exec();
        POSTGRES.start();
        var source = new PGSimpleDataSource();
        source.setUrl(POSTGRES.getJdbcUrl());
        source.setUser(POSTGRES.getUsername());
        source.setPassword(POSTGRES.getPassword());
        source.setOptions("-c statement_timeout=15000 -c lock_timeout=12000");
        jdbc = new JdbcTemplate(source);
        Path root = Path.of(System.getProperty("project.root"));

        for (String module : List.of("user-service", "portfolio-ledger-service")) {
            try (var connection = source.getConnection();
                 var resources = new DirectoryResourceAccessor(root.resolve(module).resolve("src/main/resources"))) {
                var database = DatabaseFactory.getInstance().findCorrectDatabaseImplementation(new JdbcConnection(connection));

                try (var migration = new Liquibase("db/changelog/db.changelog-master.xml", resources, database)) {
                    migration.update(new Contexts(), new LabelExpression());
                }
            }
        }

        identity = mock(WalletUserClient.class);
        context = new AnnotationConfigApplicationContext();
        context.registerBean(DataSource.class, () -> source);
        context.registerBean(DSLContext.class, () -> DSL.using(new TransactionAwareDataSourceProxy(source), SQLDialect.POSTGRES));
        context.registerBean(WalletUserClient.class, () -> identity);
        context.getEnvironment().getPropertySources().addFirst(new org.springframework.core.env.MapPropertySource("simulator-test", java.util.Map.of("tjtrade.wallet.simulator-enabled", true)));
        context.register(Transactions.class, WalletBalanceRepository.class, WalletCreationService.class, WalletService.class,
                WalletOperationRepository.class, WalletOperationService.class, FundReservationRepository.class, ReserveFundsService.class);
        context.refresh();
        service = context.getBean(WalletService.class);
        operations = context.getBean(WalletOperationService.class);
        reservations = context.getBean(ReserveFundsService.class);
    }

    @AfterAll
    static void stop() {
        if (context != null) {
            context.close();
        }

        POSTGRES.stop();
    }

    @BeforeEach
    void identityCallsDoNotHoldSqlTransaction() {
        reset(identity);
        doAnswer(invocation -> {
            assertFalse(TransactionSynchronizationManager.isActualTransactionActive());
            return null;
        }).when(identity).requireActive(any());
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    static class Transactions {
        @Bean
        PlatformTransactionManager transactionManager(DataSource source) {
            return new DataSourceTransactionManager(source);
        }
    }

    @Test
    void retriesReturnHistoricalResultsAfterOtherOperationsAndClosure() {
        UUID userId = user();
        UUID walletId = wallet(userId);
        UUID operationId = UUID.randomUUID();
        var first = operations.deposit(new DepositFundsCommand(operationId, walletId, new BigDecimal("12.34567890"), userId));
        var debit = operations.withdraw(new WithdrawFundsCommand(UUID.randomUUID(), walletId, new BigDecimal("2"), userId));
        assertEquals(WalletOperationOutcome.APPLIED, debit.outcome());
        jdbc.update("update users set status = 'DELETED' where id = ?", userId);

        var repeated = operations.deposit(new DepositFundsCommand(operationId, walletId, new BigDecimal("12.3456789000"), userId));
        assertEquals(first, repeated);
        assertEquals(new BigDecimal("10.34567890"), available(walletId));
        assertEquals(2, operationCount(walletId));
        var closed = operations.withdraw(new WithdrawFundsCommand(UUID.randomUUID(), walletId, BigDecimal.ONE, userId));
        assertEquals(WalletOperationOutcome.USER_NOT_ACTIVE, closed.outcome());
        assertEquals(new BigDecimal("10.34567890"), available(walletId));
    }

    @Test
    void rejectsChangedAmountTypeWalletAndInitiatorWithoutMutation() {
        UUID userId = user();
        UUID walletId = wallet(userId);
        UUID otherWallet = service.create(userId, "BTC").wallet().walletId();
        UUID otherUser = user();
        UUID foreignWallet = wallet(otherUser);
        UUID operationId = UUID.randomUUID();
        operations.deposit(new DepositFundsCommand(operationId, walletId, BigDecimal.TEN, userId));

        assertConflict(() -> operations.deposit(new DepositFundsCommand(operationId, walletId, BigDecimal.ONE, userId)));
        assertConflict(() -> operations.withdraw(new WithdrawFundsCommand(operationId, walletId, BigDecimal.TEN, userId)));
        assertConflict(() -> operations.deposit(new DepositFundsCommand(operationId, otherWallet, BigDecimal.TEN, userId)));
        assertConflict(() -> operations.deposit(new DepositFundsCommand(operationId, foreignWallet, BigDecimal.TEN, otherUser)));
        assertThrows(WalletException.class, () -> operations.deposit(new DepositFundsCommand(UUID.randomUUID(), walletId, BigDecimal.TEN, otherUser)));
        assertEquals(BigDecimal.TEN.setScale(8), available(walletId));
        assertEquals(1, operationCount(walletId));
        assertEquals(0, operationCount(foreignWallet));
    }

    @Test
    void insufficientFundsRemainsRejectedAfterFundingAndLockedIsUntouched() {
        UUID userId = user();
        UUID walletId = wallet(userId);
        jdbc.update("update wallet_balances set available = 2, locked = 100 where id = ?", walletId);
        UUID operationId = UUID.randomUUID();
        var command = new WithdrawFundsCommand(operationId, walletId, BigDecimal.TEN, userId);
        var rejected = operations.withdraw(command);
        assertEquals(WalletOperationOutcome.INSUFFICIENT_FUNDS, rejected.outcome());
        operations.deposit(new DepositFundsCommand(UUID.randomUUID(), walletId, BigDecimal.TEN, userId));

        assertEquals(rejected, operations.withdraw(command));
        assertEquals(new BigDecimal("12.00000000"), available(walletId));
        assertEquals(new BigDecimal("100.00000000"), service.get(userId, walletId).locked());
    }

    @Test
    void rejectsInvalidAmountsAndPersistsOverflowRejection() {
        UUID userId = user();
        UUID walletId = wallet(userId);

        for (BigDecimal amount : new BigDecimal[]{null, BigDecimal.ZERO, BigDecimal.ONE.negate(),
                new BigDecimal("0.000000001"), new BigDecimal("100000000000000000000")}) {
            assertThrows(IllegalArgumentException.class, () -> operations.deposit(
                    new DepositFundsCommand(UUID.randomUUID(), walletId, amount, userId)));
        }

        assertEquals(0, operationCount(walletId));
        jdbc.update("update wallet_balances set available = 99999999999999999999.99999999 where id = ?", walletId);
        var result = operations.deposit(new DepositFundsCommand(UUID.randomUUID(), walletId, new BigDecimal("0.00000001"), userId));
        assertEquals(WalletOperationOutcome.BALANCE_LIMIT_EXCEEDED, result.outcome());
        assertEquals(new BigDecimal("99999999999999999999.99999999"), available(walletId));
    }

    @Test
    void duplicateDepositsAndWithdrawalsEachMutateExactlyOnce() throws Exception {
        UUID userId = user();
        UUID walletId = wallet(userId);
        UUID depositId = UUID.randomUUID();
        var deposits = race(8, () -> operations.deposit(new DepositFundsCommand(depositId, walletId, BigDecimal.TEN, userId)));
        assertEquals(1, deposits.stream().distinct().count());
        assertEquals(new BigDecimal("10.00000000"), available(walletId));
        UUID withdrawalId = UUID.randomUUID();
        var withdrawals = race(8, () -> operations.withdraw(new WithdrawFundsCommand(withdrawalId, walletId, new BigDecimal("3"), userId)));
        assertEquals(1, withdrawals.stream().distinct().count());
        assertEquals(new BigDecimal("7.00000000"), available(walletId));
        assertEquals(2, operationCount(walletId));
    }

    @Test
    void differentConcurrentWithdrawalsCannotOverspend() throws Exception {
        UUID userId = user();
        UUID walletId = wallet(userId);
        operations.deposit(new DepositFundsCommand(UUID.randomUUID(), walletId, BigDecimal.TEN, userId));
        var results = race(8, () -> operations.withdraw(new WithdrawFundsCommand(UUID.randomUUID(), walletId, new BigDecimal("3"), userId)));

        assertEquals(3, results.stream().filter(value -> value.outcome() == WalletOperationOutcome.APPLIED).count());
        assertEquals(5, results.stream().filter(value -> value.outcome() == WalletOperationOutcome.INSUFFICIENT_FUNDS).count());
        assertEquals(new BigDecimal("1.00000000"), available(walletId));
    }

    @Test
    void reservationAndWithdrawalCompeteOnlyForAvailableFunds() throws Exception {
        UUID userId = user();
        UUID walletId = wallet(userId);
        operations.deposit(new DepositFundsCommand(UUID.randomUUID(), walletId, BigDecimal.TEN, userId));
        var start = new CountDownLatch(1);

        try (var executor = Executors.newFixedThreadPool(2)) {
            var withdrawal = executor.submit(() -> {
                start.await();
                return operations.withdraw(new WithdrawFundsCommand(UUID.randomUUID(), walletId, new BigDecimal("7"), userId));
            });
            var reservation = executor.submit(() -> {
                start.await();
                try {
                    reservations.reserveFunds(new ReserveFundsCommand(UUID.randomUUID(), userId, "USDT", new BigDecimal("7")));
                    return true;
                } catch (com.tj.portfolioledger.exception.ReserveFundsException exception) {
                    return false;
                }
            });
            start.countDown();
            boolean withdrawn = withdrawal.get(12, TimeUnit.SECONDS).outcome() == WalletOperationOutcome.APPLIED;
            boolean reserved = reservation.get(12, TimeUnit.SECONDS);
            assertNotEquals(withdrawn, reserved);
            assertEquals(new BigDecimal("3.00000000"), available(walletId));
            assertEquals(reserved ? new BigDecimal("7.00000000") : new BigDecimal("0.00000000"), service.get(userId, walletId).locked());
        }
    }

    @Test
    void failedResultWriteRollsBackBalanceAndIdentityThenRetrySucceeds() {
        UUID userId = user();
        UUID walletId = wallet(userId);
        UUID operationId = UUID.randomUUID();
        jdbc.execute("""
                create function reject_operation_result() returns trigger language plpgsql as $$
                begin raise exception 'Injected result persistence failure'; end $$
                """);
        jdbc.execute("create trigger reject_operation_result before update on wallet_operation for each row execute function reject_operation_result()");

        try {
            assertThrows(RuntimeException.class, () -> operations.deposit(new DepositFundsCommand(operationId, walletId, BigDecimal.TEN, userId)));
            assertEquals(BigDecimal.ZERO.setScale(8), available(walletId));
            assertEquals(0, operationCount(walletId));
        } finally {
            jdbc.execute("drop trigger reject_operation_result on wallet_operation");
            jdbc.execute("drop function reject_operation_result()");
        }

        assertEquals(WalletOperationOutcome.APPLIED, operations.deposit(new DepositFundsCommand(operationId, walletId, BigDecimal.TEN, userId)).outcome());
        assertEquals(BigDecimal.TEN.setScale(8), available(walletId));
    }

    @Test
    void simulatorIsDisabledUnlessExplicitlyEnabled() {
        var disabled = new WalletOperationService(context.getBean(WalletBalanceRepository.class), context.getBean(WalletOperationRepository.class), false);
        var exception = assertThrows(WalletOperationException.class, () -> disabled.deposit(
                new DepositFundsCommand(UUID.randomUUID(), UUID.randomUUID(), BigDecimal.ONE, UUID.randomUUID())));
        assertEquals(WalletOperationException.Reason.SIMULATOR_DISABLED, exception.getReason());
    }

    private void assertConflict(Runnable action) {
        var exception = assertThrows(WalletOperationException.class, action::run);
        assertEquals(WalletOperationException.Reason.IDEMPOTENCY_CONFLICT, exception.getReason());
    }

    private <T> List<T> race(int count, java.util.concurrent.Callable<T> action) throws Exception {
        var start = new CountDownLatch(1);

        try (var executor = Executors.newFixedThreadPool(count)) {
            var futures = new java.util.ArrayList<java.util.concurrent.Future<T>>();

            for (int i = 0; i < count; i++) {
                futures.add(executor.submit(() -> { start.await(); return action.call(); }));
            }

            start.countDown();
            var results = new java.util.ArrayList<T>();

            for (var future : futures) {
                results.add(future.get(12, TimeUnit.SECONDS));
            }

            return results;
        }
    }

    @Test
    void idempotentCommandsAndReservationsEmitOnlyActualBalanceChanges() {
        UUID userId = user();
        UUID walletId = wallet(userId);
        var command = new DepositFundsCommand(UUID.randomUUID(), walletId, BigDecimal.TEN, userId);
        operations.deposit(command);
        operations.deposit(command);
        var reserve = new ReserveFundsCommand(UUID.randomUUID(), userId, "USDT", new BigDecimal("3"));
        reservations.reserveFunds(reserve);
        reservations.reserveFunds(reserve);
        operations.withdraw(new WithdrawFundsCommand(UUID.randomUUID(), walletId, new BigDecimal("100"), userId));

        assertEquals(2L, jdbc.queryForObject("select wallet_version from wallet_balances where id = ?", Long.class, walletId));
        assertEquals(3, jdbc.queryForObject("select count(*) from wallet_balance_outbox where wallet_id = ?", Integer.class, walletId));
        var latest = jdbc.queryForMap("select available, locked from wallet_balance_outbox where wallet_id = ? and wallet_version = 2", walletId);
        assertEquals(new BigDecimal("7.00000000"), latest.get("available"));
        assertEquals(new BigDecimal("3.00000000"), latest.get("locked"));
    }

    private UUID user() {
        UUID userId = UUID.randomUUID();
        jdbc.update("insert into users (id, email, password_hash) values (?, ?, 'fixture')", userId, userId + "@operations.test");

        return userId;
    }

    private UUID wallet(UUID userId) {
        return service.create(userId, "USDT").wallet().walletId();
    }

    private BigDecimal available(UUID walletId) {
        return jdbc.queryForObject("select available from wallet_balances where id = ?", BigDecimal.class, walletId);
    }

    private int operationCount(UUID walletId) {
        return jdbc.queryForObject("select count(*) from wallet_operation where wallet_id = ?", Integer.class, walletId);
    }
}
