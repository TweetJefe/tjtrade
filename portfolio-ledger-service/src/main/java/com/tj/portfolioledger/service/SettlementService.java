package com.tj.portfolioledger.service;

import com.tj.common.event.MatchingResults;
import com.tj.messaging.OrderPlacedMessageCodec;
import com.tj.messaging.TradingDecimalRules;
import com.tj.portfolioledger.enums.WalletAsset;
import com.tj.portfolioledger.exception.SettlementException;
import com.tj.portfolioledger.jooq.tables.records.*;
import com.tj.portfolioledger.messaging.inbox.MatchingResultInboxService;
import com.tj.portfolioledger.model.SettlementAmounts;
import com.tj.portfolioledger.model.SettlementState;
import com.tj.portfolioledger.repository.SettlementRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.*;

@Service
@RequiredArgsConstructor
public class SettlementService {

    private final SettlementRepository repository;
    private final MatchingResultInboxService inbox;
    private final OrderPlacedMessageCodec commandCodec = new OrderPlacedMessageCodec();

    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 15)
    public boolean applyEvent(UUID eventId) {
        String symbol = repository.receipt(eventId).getSymbol();
        var cursor = repository.lockCursor(symbol, false)
                .orElseThrow(() -> failure("Settlement cursor was not found"));
        var receipt = repository.receipt(eventId);
        inbox.validateForSettlement(receipt);

        if ("APPLIED".equals(receipt.getStatus()) && receipt.getSequence() <= cursor.getLastAppliedSequence()) {
            return false;
        }

        apply(receipt, cursor);

        return true;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW, isolation = Isolation.READ_COMMITTED, timeout = 15)
    public boolean applyNext(String symbol) {
        var locked = repository.lockCursor(symbol, true);

        if (locked.isEmpty() || locked.get().getLastAppliedSequence().equals(locked.get().getLastReceivedSequence())) {
            return false;
        }

        var cursor = locked.get();
        apply(repository.receipt(symbol, Math.addExact(cursor.getLastAppliedSequence(), 1L)), cursor);

        return true;
    }

    private void apply(LedgerMatchingInboxRecord receipt, LedgerMatchingInboxCursorRecord cursor) {
        if (!"RECEIVED".equals(receipt.getStatus()) || !receipt.getSymbol().equals(cursor.getSymbol())
                || receipt.getSequence() != Math.addExact(cursor.getLastAppliedSequence(), 1L)) {
            throw failure("Settlement must apply exactly the next received market sequence");
        }

        var event = inbox.validateForSettlement(receipt);
        var batch = event.payload();
        String[] assets = batch.symbol().split("_", -1);
        String base = WalletAsset.fromCode(assets[0]).name();
        String quote = WalletAsset.fromCode(assets[1]).name();
        var orderIds = new TreeSet<UUID>(Comparator.comparing(UUID::toString));
        orderIds.add(batch.orderId());

        for (var fill : batch.fills()) {
            orderIds.add(fill.buyOrderId());
            orderIds.add(fill.sellOrderId());
        }

        var orders = new LinkedHashMap<UUID, OrdersRecord>();
        var reservations = new LinkedHashMap<UUID, FundReservationRecord>();
        var filled = new HashMap<UUID, BigDecimal>();
        var commands = new HashMap<UUID, OutboxEventRecord>();

        for (UUID orderId : orderIds) {
            orders.put(orderId, repository.lockOrder(orderId));
        }

        for (UUID orderId : orderIds) {
            var reservation = repository.lockReservation(orderId);
            var order = orders.get(orderId);
            var command = repository.orderCommand(orderId);
            validateOrder(order, reservation, command, batch.symbol());
            reservations.put(orderId, reservation);
            commands.put(orderId, command);
            filled.put(orderId, order.getFilledQuantity());
        }

        if (orders.get(batch.orderId()).getFilledQuantity().signum() != 0) {
            throw failure("An incoming order result cannot start with previously applied fills");
        }

        var deltas = new TreeMap<SettlementState.WalletKey, SettlementState.Delta>();
        var sources = new HashSet<SettlementState.WalletKey>();

        for (var order : orders.values()) {
            var key = key(order.getUserId(), "BUY".equals(order.getSide()) ? quote : base);
            sources.add(key);
            delta(deltas, key, BigDecimal.ZERO, BigDecimal.ZERO);
        }

        for (var fill : batch.fills()) {
            var buy = orders.get(fill.buyOrderId());
            var sell = orders.get(fill.sellOrderId());

            if (!"BUY".equals(buy.getSide()) || !"SELL".equals(sell.getSide())
                    || !buy.getUserId().equals(fill.buyerUserId()) || !sell.getUserId().equals(fill.sellerUserId())) {
                throw failure("Trade sides or participants do not match ledger orders");
            }

            UUID makerId = batch.orderId().equals(fill.buyOrderId()) ? fill.sellOrderId() : fill.buyOrderId();
            var maker = orders.get(makerId);
            var makerCommand = commands.get(makerId);

            if (makerCommand.getSequence() >= batch.sequence() || maker.getPrice().compareTo(fill.price()) != 0) {
                throw failure("Trade must execute at an earlier resting order's limit price");
            }

            var makerReceipt = repository.receipt(batch.symbol(), makerCommand.getSequence());

            if (!"APPLIED".equals(makerReceipt.getStatus()) || !makerId.equals(makerReceipt.getOrderId())) {
                throw failure("Maker admission result has not been applied consistently");
            }

            var amounts = SettlementAmounts.forFill(buy.getPrice(), sell.getPrice(), fill.price(), fill.quantity());
            addFill(buy, filled, fill.quantity());
            addFill(sell, filled, fill.quantity());
            delta(deltas, key(buy.getUserId(), quote), amounts.buyerPriceImprovement(), amounts.buyerReservationDebit().negate());
            delta(deltas, key(sell.getUserId(), quote), amounts.quoteAmount(), BigDecimal.ZERO);
            delta(deltas, key(sell.getUserId(), base), BigDecimal.ZERO, amounts.baseQuantity().negate());
            delta(deltas, key(buy.getUserId(), base), amounts.baseQuantity(), BigDecimal.ZERO);
        }

        BigDecimal incomingRemaining = orders.get(batch.orderId()).getQuantity().subtract(filled.get(batch.orderId()));

        if (incomingRemaining.compareTo(batch.remainingQuantity()) != 0) {
            throw failure("Incoming remainder does not match applied fills");
        }

        var conservation = new HashMap<String, BigDecimal>();

        for (var entry : deltas.entrySet()) {
            conservation.merge(entry.getKey().asset(), entry.getValue().available().add(entry.getValue().locked()), BigDecimal::add);
        }

        if (conservation.values().stream().anyMatch(value -> value.signum() != 0)) {
            throw failure("Settlement does not conserve each asset");
        }

        var wallets = new TreeMap<SettlementState.WalletKey, WalletBalancesRecord>();

        for (var key : deltas.keySet()) {
            var wallet = repository.lockWallet(key, sources.contains(key));

            if (wallet.getLocked().compareTo(repository.activeReservations(key)) != 0) {
                throw failure("Wallet locked balance does not equal its active reservation history");
            }

            wallets.put(key, wallet);
        }

        // One net update per wallet also handles same-owner trades and emits one changed snapshot.
        for (var entry : deltas.entrySet()) {
            repository.updateWallet(wallets.get(entry.getKey()), entry.getValue());
        }

        for (UUID orderId : orderIds) {
            var order = orders.get(orderId);
            BigDecimal applied = filled.get(orderId);

            if (applied.compareTo(order.getFilledQuantity()) != 0) {
                BigDecimal remaining = order.getQuantity().subtract(applied);
                repository.updateOrder(order, applied, remaining.signum() == 0 ? "FILLED" : "PARTIALLY_FILLED");
                repository.updateReservation(reservations.get(orderId), expectedReserve(order, remaining));
            }
        }

        for (var fill : batch.fills()) {
            repository.insertTrade(fill, batch.symbol(), batch.eventId());
        }

        repository.markApplied(receipt, cursor.getLastAppliedSequence());
    }

    private void validateOrder(OrdersRecord order, FundReservationRecord reservation, OutboxEventRecord row, String symbol) {
        var command = commandCodec.decode(row.getPayload().data());
        var original = command.payload();
        TradingDecimalRules.requirePrice(order.getPrice());
        TradingDecimalRules.requireQuantity(order.getQuantity());
        BigDecimal remaining = order.getQuantity().subtract(order.getFilledQuantity());
        String status = order.getFilledQuantity().signum() == 0 ? "NEW" : "PARTIALLY_FILLED";

        if (!symbol.equals(order.getSymbol()) || !"LIMIT".equals(order.getType()) || !status.equals(order.getStatus())
                || order.getFilledQuantity().signum() < 0 || remaining.signum() <= 0
                || !order.getId().equals(original.orderId()) || !order.getUserId().equals(original.userId())
                || !order.getSide().equals(original.side().name()) || !symbol.equals(original.symbol())
                || order.getPrice().compareTo(original.price()) != 0 || order.getQuantity().compareTo(original.quantity()) != 0
                || !row.getEventId().equals(command.eventId()) || row.getSequence() != command.sequence()
                || !order.getId().equals(row.getCorrelationId()) || !symbol.equals(row.getAggregateKey())
                || row.getSchemaVersion() != command.schemaVersion() || !row.getEventType().equals(command.eventType())
                || !row.getCreatedAt().toInstant().equals(command.occurredAt())
                || !row.getPayloadHash().equals(commandCodec.payloadHash(row.getPayload().data()))
                || repository.hasUnverifiedTrades(order.getId())
                || repository.recordedFills(order.getId()).compareTo(order.getFilledQuantity()) != 0) {
            throw failure("Order state or admission/trade history is inconsistent");
        }

        String[] assets = symbol.split("_", -1);
        String asset = "BUY".equals(order.getSide()) ? assets[1] : assets[0];

        if (!order.getUserId().equals(reservation.getUserId()) || !asset.equals(reservation.getAsset())
                || !"ACTIVE".equals(reservation.getStatus())
                || reservation.getAmount().compareTo(expectedReserve(order, order.getQuantity())) != 0
                || reservation.getRemainingAmount().compareTo(expectedReserve(order, remaining)) != 0) {
            throw failure("Order reservation does not match its owner, asset or unfilled quantity");
        }
    }

    private BigDecimal expectedReserve(OrdersRecord order, BigDecimal remaining) {
        return "BUY".equals(order.getSide())
                ? SettlementAmounts.remainingBuyReservation(order.getPrice(), remaining)
                : SettlementAmounts.remainingSellReservation(remaining);
    }

    private void addFill(OrdersRecord order, Map<UUID, BigDecimal> filled, BigDecimal quantity) {
        BigDecimal next = filled.get(order.getId()).add(quantity);

        if (next.compareTo(order.getQuantity()) > 0) {
            throw failure("Trade overfills an order");
        }

        filled.put(order.getId(), next);
    }

    private SettlementState.WalletKey key(UUID userId, String asset) {
        return new SettlementState.WalletKey(userId, asset);
    }

    private void delta(Map<SettlementState.WalletKey, SettlementState.Delta> deltas,
            SettlementState.WalletKey key, BigDecimal available, BigDecimal locked) {
        deltas.merge(key, new SettlementState.Delta(available, locked), SettlementState.Delta::plus);
    }

    private SettlementException failure(String message) {
        return new SettlementException(message);
    }
}
