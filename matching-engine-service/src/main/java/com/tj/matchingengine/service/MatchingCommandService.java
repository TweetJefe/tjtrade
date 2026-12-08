package com.tj.matchingengine.service;

import com.tj.common.enums.OrderSide;
import com.tj.common.event.MatchingResults;
import com.tj.common.event.OrderPlacedEvent;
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

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public boolean apply(String key, String json) {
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

            if (!hash.equals(previous.hash()) || !key.equals(previous.symbol())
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
}
