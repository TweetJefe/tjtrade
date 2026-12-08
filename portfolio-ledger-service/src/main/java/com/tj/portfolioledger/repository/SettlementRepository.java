package com.tj.portfolioledger.repository;

import com.tj.common.event.MatchingResults;
import com.tj.portfolioledger.exception.SettlementException;
import com.tj.portfolioledger.jooq.tables.records.*;
import com.tj.portfolioledger.messaging.inbox.MatchingResultInbox;
import com.tj.portfolioledger.model.SettlementState;
import lombok.RequiredArgsConstructor;
import org.jooq.DSLContext;
import org.jooq.impl.DSL;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static com.tj.portfolioledger.jooq.Tables.*;

@Repository
@RequiredArgsConstructor
@Transactional(propagation = Propagation.MANDATORY)
public class SettlementRepository {

    private static final BigDecimal MAXIMUM = new BigDecimal("100000000000000000000");
    private final DSLContext dsl;

    @Transactional(propagation = Propagation.SUPPORTS, readOnly = true)
    public List<String> pendingMarkets() {
        return dsl.select(LEDGER_MATCHING_INBOX_CURSOR.SYMBOL)
                .from(LEDGER_MATCHING_INBOX_CURSOR)
                .where(LEDGER_MATCHING_INBOX_CURSOR.CONSUMER.eq(MatchingResultInbox.CONSUMER))
                .and(LEDGER_MATCHING_INBOX_CURSOR.LAST_APPLIED_SEQUENCE.lt(LEDGER_MATCHING_INBOX_CURSOR.LAST_RECEIVED_SEQUENCE))
                .orderBy(LEDGER_MATCHING_INBOX_CURSOR.SYMBOL)
                .limit(100)
                .fetch(LEDGER_MATCHING_INBOX_CURSOR.SYMBOL);
    }

    public Optional<LedgerMatchingInboxCursorRecord> lockCursor(String symbol, boolean skipLocked) {
        var query = dsl.selectFrom(LEDGER_MATCHING_INBOX_CURSOR)
                .where(LEDGER_MATCHING_INBOX_CURSOR.CONSUMER.eq(MatchingResultInbox.CONSUMER))
                .and(LEDGER_MATCHING_INBOX_CURSOR.SYMBOL.eq(symbol))
                .forUpdate();

        return skipLocked ? query.skipLocked().fetchOptional() : query.fetchOptional();
    }

    public LedgerMatchingInboxRecord receipt(String symbol, long sequence) {
        return dsl.selectFrom(LEDGER_MATCHING_INBOX)
                .where(LEDGER_MATCHING_INBOX.CONSUMER.eq(MatchingResultInbox.CONSUMER))
                .and(LEDGER_MATCHING_INBOX.SYMBOL.eq(symbol))
                .and(LEDGER_MATCHING_INBOX.SEQUENCE.eq(sequence))
                .fetchOptional()
                .orElseThrow(() -> new SettlementException("Settlement Inbox sequence has a gap"));
    }

    public LedgerMatchingInboxRecord receipt(UUID eventId) {
        return dsl.selectFrom(LEDGER_MATCHING_INBOX)
                .where(LEDGER_MATCHING_INBOX.CONSUMER.eq(MatchingResultInbox.CONSUMER))
                .and(LEDGER_MATCHING_INBOX.EVENT_ID.eq(eventId))
                .fetchOptional()
                .orElseThrow(() -> new SettlementException("Settlement Inbox receipt was not found"));
    }

    public OrdersRecord lockOrder(UUID orderId) {
        return dsl.selectFrom(ORDERS)
                .where(ORDERS.ID.eq(orderId))
                .forUpdate()
                .fetchOptional()
                .orElseThrow(() -> new SettlementException("Settlement order was not found"));
    }

    public FundReservationRecord lockReservation(UUID orderId) {
        return dsl.selectFrom(FUND_RESERVATION)
                .where(FUND_RESERVATION.ORDER_ID.eq(orderId))
                .forUpdate()
                .fetchOptional()
                .orElseThrow(() -> new SettlementException("Settlement reservation was not found"));
    }

    public OutboxEventRecord orderCommand(UUID orderId) {
        return dsl.selectFrom(OUTBOX_EVENT)
                .where(OUTBOX_EVENT.CORRELATION_ID.eq(orderId))
                .and(OUTBOX_EVENT.STREAM.eq(com.tj.common.event.TradingMessages.MATCHING_COMMANDS))
                .and(OUTBOX_EVENT.EVENT_TYPE.eq(com.tj.common.event.TradingMessages.ORDER_PLACED))
                .fetchOptional()
                .orElseThrow(() -> new SettlementException("Settlement order has no admission command"));
    }

    public BigDecimal recordedFills(UUID orderId) {
        return dsl.select(DSL.coalesce(DSL.sum(TRADES.QUANTITY), BigDecimal.ZERO))
                .from(TRADES)
                .where(TRADES.BUY_ORDER_ID.eq(orderId).or(TRADES.SELL_ORDER_ID.eq(orderId)))
                .fetchSingle(0, BigDecimal.class);
    }

    public boolean hasUnverifiedTrades(UUID orderId) {
        return dsl.fetchExists(dsl.selectOne()
                .from(TRADES)
                .leftJoin(LEDGER_MATCHING_INBOX)
                .on(LEDGER_MATCHING_INBOX.CONSUMER.eq(TRADES.SOURCE_CONSUMER))
                .and(LEDGER_MATCHING_INBOX.EVENT_ID.eq(TRADES.SOURCE_EVENT_ID))
                .where(TRADES.BUY_ORDER_ID.eq(orderId).or(TRADES.SELL_ORDER_ID.eq(orderId)))
                .and(TRADES.SOURCE_CONSUMER.isNull()
                        .or(TRADES.SOURCE_CONSUMER.ne(MatchingResultInbox.CONSUMER))
                        .or(LEDGER_MATCHING_INBOX.STATUS.ne("APPLIED"))));
    }

    public WalletBalancesRecord lockWallet(SettlementState.WalletKey key, boolean required) {
        if (!required) {
            dsl.insertInto(WALLET_BALANCES)
                    .set(WALLET_BALANCES.USER_ID, key.userId())
                    .set(WALLET_BALANCES.CURRENCY, key.asset())
                    .set(WALLET_BALANCES.AVAILABLE, BigDecimal.ZERO)
                    .set(WALLET_BALANCES.LOCKED, BigDecimal.ZERO)
                    .onConflict(WALLET_BALANCES.USER_ID, WALLET_BALANCES.CURRENCY)
                    .doNothing()
                    .execute();
        }

        return dsl.selectFrom(WALLET_BALANCES)
                .where(WALLET_BALANCES.USER_ID.eq(key.userId()))
                .and(WALLET_BALANCES.CURRENCY.eq(key.asset()))
                .forUpdate()
                .fetchOptional()
                .orElseThrow(() -> new SettlementException("Reserved source wallet was not found"));
    }

    public BigDecimal activeReservations(SettlementState.WalletKey key) {
        return dsl.select(DSL.coalesce(DSL.sum(FUND_RESERVATION.REMAINING_AMOUNT), BigDecimal.ZERO))
                .from(FUND_RESERVATION)
                .where(FUND_RESERVATION.USER_ID.eq(key.userId()))
                .and(FUND_RESERVATION.ASSET.eq(key.asset()))
                .and(FUND_RESERVATION.STATUS.eq("ACTIVE"))
                .fetchSingle(0, BigDecimal.class);
    }

    public void updateWallet(WalletBalancesRecord before, SettlementState.Delta delta) {
        BigDecimal available = before.getAvailable().add(delta.available());
        BigDecimal locked = before.getLocked().add(delta.locked());

        if (available.signum() < 0 || locked.signum() < 0 || available.compareTo(MAXIMUM) >= 0 || locked.compareTo(MAXIMUM) >= 0) {
            throw new SettlementException("Settlement would violate wallet balance limits");
        }

        if (delta.available().signum() == 0 && delta.locked().signum() == 0) {
            return;
        }

        requireOne(dsl.update(WALLET_BALANCES)
                .set(WALLET_BALANCES.AVAILABLE, available)
                .set(WALLET_BALANCES.LOCKED, locked)
                .set(WALLET_BALANCES.UPDATED_AT, OffsetDateTime.now(ZoneOffset.UTC))
                .where(WALLET_BALANCES.ID.eq(before.getId()))
                .and(WALLET_BALANCES.AVAILABLE.eq(before.getAvailable()))
                .and(WALLET_BALANCES.LOCKED.eq(before.getLocked()))
                .and(WALLET_BALANCES.WALLET_VERSION.eq(before.getWalletVersion()))
                .execute());
    }

    public void updateOrder(OrdersRecord before, BigDecimal filled, String status) {
        requireOne(dsl.update(ORDERS)
                .set(ORDERS.FILLED_QUANTITY, filled)
                .set(ORDERS.STATUS, status)
                .set(ORDERS.UPDATED_AT, OffsetDateTime.now(ZoneOffset.UTC))
                .where(ORDERS.ID.eq(before.getId()))
                .and(ORDERS.FILLED_QUANTITY.eq(before.getFilledQuantity()))
                .and(ORDERS.STATUS.eq(before.getStatus()))
                .execute());
    }

    public void updateReservation(FundReservationRecord before, BigDecimal remaining) {
        requireOne(dsl.update(FUND_RESERVATION)
                .set(FUND_RESERVATION.REMAINING_AMOUNT, remaining)
                .set(FUND_RESERVATION.STATUS, remaining.signum() == 0 ? "CONSUMED" : "ACTIVE")
                .set(FUND_RESERVATION.UPDATED_AT, OffsetDateTime.now(ZoneOffset.UTC))
                .where(FUND_RESERVATION.ORDER_ID.eq(before.getOrderId()))
                .and(FUND_RESERVATION.REMAINING_AMOUNT.eq(before.getRemainingAmount()))
                .and(FUND_RESERVATION.STATUS.eq("ACTIVE"))
                .execute());
    }

    public void insertTrade(MatchingResults.Fill fill, String symbol, UUID eventId) {
        // A pre-existing trade in an unapplied batch is an inconsistency, never permission to debit again.
        requireOne(dsl.insertInto(TRADES)
                .set(TRADES.ID, fill.tradeId())
                .set(TRADES.BUY_ORDER_ID, fill.buyOrderId())
                .set(TRADES.SELL_ORDER_ID, fill.sellOrderId())
                .set(TRADES.SYMBOL, symbol)
                .set(TRADES.PRICE, fill.price())
                .set(TRADES.QUANTITY, fill.quantity())
                .set(TRADES.EXECUTED_AT, OffsetDateTime.ofInstant(fill.executedAt(), ZoneOffset.UTC))
                .set(TRADES.SOURCE_CONSUMER, MatchingResultInbox.CONSUMER)
                .set(TRADES.SOURCE_EVENT_ID, eventId)
                .execute());
    }

    public void markApplied(LedgerMatchingInboxRecord receipt, long previous) {
        requireOne(dsl.update(LEDGER_MATCHING_INBOX)
                .set(LEDGER_MATCHING_INBOX.STATUS, "APPLIED")
                .set(LEDGER_MATCHING_INBOX.APPLIED_AT, OffsetDateTime.now(ZoneOffset.UTC))
                .where(LEDGER_MATCHING_INBOX.CONSUMER.eq(MatchingResultInbox.CONSUMER))
                .and(LEDGER_MATCHING_INBOX.EVENT_ID.eq(receipt.getEventId()))
                .and(LEDGER_MATCHING_INBOX.STATUS.eq("RECEIVED"))
                .execute());
        requireOne(dsl.update(LEDGER_MATCHING_INBOX_CURSOR)
                .set(LEDGER_MATCHING_INBOX_CURSOR.LAST_APPLIED_SEQUENCE, Math.addExact(previous, 1L))
                .where(LEDGER_MATCHING_INBOX_CURSOR.CONSUMER.eq(MatchingResultInbox.CONSUMER))
                .and(LEDGER_MATCHING_INBOX_CURSOR.SYMBOL.eq(receipt.getSymbol()))
                .and(LEDGER_MATCHING_INBOX_CURSOR.LAST_APPLIED_SEQUENCE.eq(previous))
                .and(LEDGER_MATCHING_INBOX_CURSOR.LAST_RECEIVED_SEQUENCE.ge(receipt.getSequence()))
                .execute());
    }

    private void requireOne(int count) {
        if (count != 1) {
            throw new SettlementException("Settlement conditional write did not affect exactly one row");
        }
    }
}
