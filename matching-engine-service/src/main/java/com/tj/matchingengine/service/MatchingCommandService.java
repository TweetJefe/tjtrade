package com.tj.matchingengine.service;

import com.tj.common.enums.OrderSide;
import com.tj.common.event.MatchingResults;
import com.tj.common.event.OrderPlacedEvent;
import com.tj.common.event.TradingMessages;
import com.tj.messaging.OrderCancellationMessageCodec;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.json.JsonMapper;
import com.tj.matchingengine.repository.MatchingRepository;
import com.tj.messaging.OrderPlacedMessageCodec;
import com.tj.messaging.MatchingResultIds;
import com.tj.messaging.MatchingResultMessageCodec;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class MatchingCommandService {

    private final MatchingRepository repository;
    private final OrderPlacedMessageCodec codec = new OrderPlacedMessageCodec();
    private final MatchingResultMessageCodec resultCodec = new MatchingResultMessageCodec();
    private final OrderCancellationMessageCodec cancellationCodec = new OrderCancellationMessageCodec();
    private final JsonMapper commandMapper = JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public boolean apply(String key, String json) {
        try {
            var type = commandMapper.readTree(json).get("eventType");
            if (type == null || !type.isString()) {
                throw new IllegalArgumentException("Matching command event type is required");
            }
            return switch (type.asString()) {
                case TradingMessages.ORDER_PLACED -> applyPlacement(key, json);
                case TradingMessages.ORDER_CANCELLATION_REQUESTED -> applyCancellation(key, json);
                default -> throw new IllegalArgumentException("Unsupported matching command type");
            };
        } catch (JacksonException exception) {
            throw new IllegalArgumentException("Invalid matching command JSON", exception);
        }
    }

    private boolean applyPlacement(String key, String json) {
        var message = codec.decode(json);
        OrderPlacedEvent order = message.payload();

        if (!order.symbol().matches("[A-Z0-9]+_[A-Z0-9]+") || order.symbol().length() > 20
                || !message.aggregateKey().equals(key)) {
            throw new IllegalArgumentException("Command market does not match the Kafka key");
        }

        String hash = codec.payloadHash(json);
        long position = repository.lockMarket(key);
        var receipt = repository.findReceipt(message.eventId());

        if (receipt.isPresent()) {
            var previous = receipt.get();

            if (!TradingMessages.ORDER_PLACED.equals(previous.commandType()) || previous.cancellationId() != null
                    || !hash.equals(previous.hash()) || !key.equals(previous.symbol())
                    || message.sequence() != previous.sequence() || !order.orderId().equals(previous.orderId())
                    || previous.sequence() > position) {
                throw new IllegalStateException("Duplicate command has conflicting content or history");
            }

            repository.requireResult(message.eventId(), key, message.sequence(), order.orderId());

            return false;
        }

        if (message.sequence() != Math.addExact(position, 1L)) {
            throw new IllegalStateException("Matching command sequence is not contiguous");
        }

        repository.insertOrder(message);
        BigDecimal remaining = order.quantity();
        var fills = new ArrayList<MatchingResults.Fill>();
        Instant executedAt = Instant.now().truncatedTo(ChronoUnit.MICROS);

        for (var maker : repository.matchingMakers(order)) {
            if (remaining.signum() == 0) {
                break;
            }

            BigDecimal quantity = remaining.min(maker.remainingQuantity());
            boolean incomingBuy = order.side() == OrderSide.BUY;
            fills.add(new MatchingResults.Fill(
                    MatchingResultIds.tradeId(message.eventId(), maker.orderId()),
                    incomingBuy ? order.orderId() : maker.orderId(),
                    incomingBuy ? maker.orderId() : order.orderId(),
                    incomingBuy ? order.userId() : maker.userId(),
                    incomingBuy ? maker.userId() : order.userId(),
                    maker.price(), quantity, executedAt
            ));
            repository.fill(maker.orderId(), quantity);
            repository.fill(order.orderId(), quantity);
            remaining = remaining.subtract(quantity);
        }

        UUID resultId = MatchingResultIds.eventId(message.eventId());
        var result = new MatchingResults.Batch(resultId, message.eventId(), order.orderId(), key,
                message.sequence(), remaining, fills);
        repository.saveResult(resultId, message.eventId(), key, message.sequence(), resultCodec.encodeBatch(result));
        repository.recordReceipt(message, hash);
        repository.advance(key, position);

        return true;
    }

    private boolean applyCancellation(String key, String json) {
        var message = cancellationCodec.decode(json);
        var command = message.payload();
        if (!message.aggregateKey().equals(key)) {
            throw new IllegalArgumentException("Cancellation market does not match the Kafka key");
        }
        String hash = cancellationCodec.payloadHash(json);
        long position = repository.lockMarket(key);
        var existing = repository.findReceipt(message.eventId());
        if (existing.isPresent()) {
            var previous = existing.get();
            if (!TradingMessages.ORDER_CANCELLATION_REQUESTED.equals(previous.commandType())
                    || !command.cancellationId().equals(previous.cancellationId())
                    || !command.orderId().equals(previous.orderId()) || !hash.equals(previous.hash())
                    || !key.equals(previous.symbol()) || previous.sequence() != message.sequence()
                    || previous.sequence() > position) {
                throw new IllegalStateException("Duplicate cancellation command has conflicting content or history");
            }
            repository.requireCancellationResult(message);
            return false;
        }
        if (message.sequence() != Math.addExact(position, 1L)) {
            throw new IllegalStateException("Matching command sequence is not contiguous");
        }

        var target = repository.cancellationTarget(key, command.orderId());
        MatchingResults.CancellationReason reason = null;
        BigDecimal cancelled = BigDecimal.ZERO;
        if (target.isEmpty()) {
            reason = MatchingResults.CancellationReason.ORDER_NOT_FOUND;
        } else if (!target.get().userId().equals(command.userId())) {
            reason = MatchingResults.CancellationReason.OWNER_MISMATCH;
        } else if (target.get().cancelledQuantity().signum() > 0) {
            reason = MatchingResults.CancellationReason.ORDER_CANCELLED;
        } else if (target.get().remainingQuantity().signum() == 0) {
            reason = MatchingResults.CancellationReason.ORDER_FILLED;
        } else {
            cancelled = target.get().remainingQuantity();
            repository.cancel(command.orderId(), cancelled);
        }
        var result = new MatchingResults.Cancellation(MatchingResultIds.eventId(message.eventId()), message.eventId(),
                command.cancellationId(), command.orderId(), command.userId(), key, message.sequence(),
                reason == null ? MatchingResults.CancellationOutcome.CANCELLED : MatchingResults.CancellationOutcome.REJECTED,
                reason, cancelled);
        // Rejections consume their command sequence too; they must never leave a hole in the result stream.
        repository.saveCancellationResult(result);
        repository.recordCancellationReceipt(message, hash);
        repository.advance(key, position);
        return true;
    }

}
