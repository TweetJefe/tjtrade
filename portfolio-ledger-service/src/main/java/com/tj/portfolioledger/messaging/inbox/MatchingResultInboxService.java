package com.tj.portfolioledger.messaging.inbox;

import com.tj.common.enums.OrderSide;
import com.tj.common.event.MatchingResults;
import com.tj.common.event.TradingMessages;
import com.tj.messaging.MatchingResultMessageCodec;
import com.tj.messaging.OrderPlacedMessageCodec;
import com.tj.portfolioledger.exception.MatchingResultInboxException;
import com.tj.portfolioledger.jooq.tables.records.LedgerMatchingInboxRecord;
import com.tj.portfolioledger.repository.MatchingResultInboxRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;

import static com.tj.portfolioledger.exception.MatchingResultInboxException.Reason.*;

@Service
@RequiredArgsConstructor
public class MatchingResultInboxService {

    private final MatchingResultInboxRepository repository;
    private final MatchingResultMessageCodec codec = new MatchingResultMessageCodec();
    private final OrderPlacedMessageCodec commandCodec = new OrderPlacedMessageCodec();

    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 10)
    public MatchingResultInbox.Result receive(String key, String json) {
        var event = codec.decode(key, json);
        String canonical = codec.encode(event);
        String hash = codec.payloadHash(canonical);
        long position = repository.lockMarket(key);
        var existing = repository.find(event.eventId());

        if (existing.isPresent()) {
            return duplicate(existing.get(), event, hash, position);
        }

        if (event.sequence() != Math.addExact(position, 1L)) {
            throw failure(SEQUENCE_GAP, "Matching result sequence is not contiguous");
        }

        requireOriginalCommand(event);

        if (!repository.insertIfAbsent(event, canonical, hash)) {
            return duplicate(repository.find(event.eventId())
                    .orElseThrow(() -> failure(INCONSISTENT_RECEIPT, "Conflicting Inbox receipt was not found")),
                    event, hash, position);
        }

        repository.advance(key, position);

        return new MatchingResultInbox.Result(event.eventId(), MatchingResultInbox.Outcome.RECEIVED);
    }

    private MatchingResultInbox.Result duplicate(LedgerMatchingInboxRecord receipt,
            TradingMessages.Envelope<MatchingResults.Batch> event, String hash, long position) {
        validateStored(receipt);

        if (!hash.equals(receipt.getPayloadHash()) || !event.aggregateKey().equals(receipt.getSymbol())
                || event.sequence() != receipt.getSequence()) {
            throw failure(EVENT_CONFLICT, "Matching result event ID is associated with different content");
        }

        if (receipt.getSequence() > position) {
            throw failure(INCONSISTENT_RECEIPT, "Inbox receipt exceeds the receive cursor");
        }

        MatchingResultInbox.Outcome outcome = switch (receipt.getStatus()) {
            case "RECEIVED" -> MatchingResultInbox.Outcome.ALREADY_RECEIVED;
            case "APPLIED" -> MatchingResultInbox.Outcome.ALREADY_APPLIED;
            default -> throw failure(INCONSISTENT_RECEIPT, "Inbox receipt has an unsupported status");
        };

        return new MatchingResultInbox.Result(event.eventId(), outcome);
    }

    @Transactional(propagation = org.springframework.transaction.annotation.Propagation.MANDATORY)
    public TradingMessages.Envelope<MatchingResults.Batch> validateForSettlement(LedgerMatchingInboxRecord receipt) {
        var stored = validateStored(receipt);
        requireOriginalCommand(stored);

        return stored;
    }

    private TradingMessages.Envelope<MatchingResults.Batch> validateStored(LedgerMatchingInboxRecord receipt) {
        var stored = codec.decode(receipt.getPayload().data());

        if (!MatchingResultInbox.CONSUMER.equals(receipt.getConsumer())
                || !codec.payloadHash(receipt.getPayload().data()).equals(receipt.getPayloadHash())
                || !receipt.getEventId().equals(stored.eventId())
                || !receipt.getCommandEventId().equals(stored.payload().commandEventId())
                || !receipt.getOrderId().equals(stored.payload().orderId())
                || !receipt.getSymbol().equals(stored.aggregateKey()) || receipt.getSequence() != stored.sequence()
                || receipt.getSchemaVersion() != stored.schemaVersion()) {
            throw failure(INCONSISTENT_RECEIPT, "Stored Inbox receipt has inconsistent content or receive history");
        }

        return stored;
    }

    private void requireOriginalCommand(TradingMessages.Envelope<MatchingResults.Batch> event) {
        var batch = event.payload();
        var row = repository.findCommand(batch.commandEventId())
                .orElseThrow(() -> failure(UNKNOWN_COMMAND, "Matching result has no original ledger command"));
        var command = commandCodec.decode(row.getPayload().data());
        var order = command.payload();
        BigDecimal quantity = batch.fills().stream()
                .map(MatchingResults.Fill::quantity)
                .reduce(batch.remainingQuantity(), BigDecimal::add);

        if (!TradingMessages.MATCHING_COMMANDS.equals(row.getStream()) || !TradingMessages.ORDER_PLACED.equals(row.getEventType())
                || row.getSchemaVersion() != TradingMessages.SCHEMA_VERSION
                || !row.getEventId().equals(command.eventId()) || !row.getCorrelationId().equals(order.orderId())
                || !row.getAggregateKey().equals(command.aggregateKey()) || row.getSequence() != command.sequence()
                || !row.getCreatedAt().toInstant().equals(command.occurredAt())
                || !row.getPayloadHash().equals(commandCodec.payloadHash(row.getPayload().data()))
                || !batch.orderId().equals(order.orderId()) || !event.aggregateKey().equals(order.symbol())
                || event.sequence() != command.sequence() || order.quantity().compareTo(quantity) != 0) {
            throw failure(INCONSISTENT_COMMAND, "Matching result conflicts with its original ledger command");
        }

        for (var fill : batch.fills()) {
            boolean buy = order.side() == OrderSide.BUY;
            var orderId = buy ? fill.buyOrderId() : fill.sellOrderId();
            var userId = buy ? fill.buyerUserId() : fill.sellerUserId();
            int price = fill.price().compareTo(order.price());

            if (!order.orderId().equals(orderId) || !order.userId().equals(userId)
                    || (buy && price > 0) || (!buy && price < 0)) {
                throw failure(INCONSISTENT_COMMAND, "Matching fill conflicts with the incoming order owner, side or limit");
            }
        }
    }

    private MatchingResultInboxException failure(MatchingResultInboxException.Reason reason, String message) {
        return new MatchingResultInboxException(reason, message);
    }
}
