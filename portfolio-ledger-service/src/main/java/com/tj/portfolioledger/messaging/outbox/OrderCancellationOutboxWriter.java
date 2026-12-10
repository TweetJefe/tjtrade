package com.tj.portfolioledger.messaging.outbox;

import com.tj.common.event.OrderCancellationRequested;
import com.tj.common.event.TradingMessages;
import com.tj.messaging.OrderCancellationMessageCodec;
import com.tj.portfolioledger.jooq.tables.records.OrderCancellationRecord;
import com.tj.portfolioledger.repository.OutboxPublishCursorRepository;
import com.tj.portfolioledger.repository.OutboxRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
@RequiredArgsConstructor
@Transactional(propagation = Propagation.MANDATORY)
public class OrderCancellationOutboxWriter {
    private final OutboxRepository repository;
    private final OutboxPublishCursorRepository cursorRepository;
    private final OrderCancellationMessageCodec codec = new OrderCancellationMessageCodec();

    /** The caller holds the order lock, serializing both new requests and retries. */
    public void ensureRequested(OrderCancellationRecord request) {
        if (!"REQUESTED".equals(request.getStatus())) {
            throw new IllegalArgumentException("Only accepted cancellation requests have matching commands");
        }
        var existing = repository.findCancellationRequested(request.getCancellationId());
        if (existing.isPresent()) {
            var row = existing.get();
            String expected = codec.encode(envelope(request, row.getEventId(), row.getSequence()));
            if (!request.getSymbol().equals(row.getAggregateKey())
                    || row.getSchemaVersion() != TradingMessages.SCHEMA_VERSION
                    || !request.getRequestedAt().toInstant().equals(row.getCreatedAt().toInstant())
                    || !expected.equals(codec.canonicalize(row.getPayload().data()))
                    || !codec.payloadHash(expected).equals(row.getPayloadHash())) {
                throw new IllegalStateException("Cancellation request has an inconsistent Outbox command");
            }
            return;
        }

        // Also repairs pre-Outbox REQUESTED receipts on their first authenticated retry.
        long sequence = repository.nextSequence(TradingMessages.MATCHING_COMMANDS, request.getSymbol());
        var message = envelope(request, UUID.randomUUID(), sequence);
        String payload = codec.encode(message);
        repository.insert(message, payload, codec.payloadHash(payload));
        if (sequence == 1) {
            cursorRepository.initializeIfAbsent(message.stream(), message.aggregateKey());
        }
    }

    private TradingMessages.Envelope<OrderCancellationRequested> envelope(
            OrderCancellationRecord request, UUID eventId, long sequence) {
        var occurredAt = request.getRequestedAt().toInstant();
        var payload = new OrderCancellationRequested(request.getCancellationId(), request.getOrderId(),
                request.getUserId(), request.getSymbol(), occurredAt);
        return new TradingMessages.Envelope<>(eventId, TradingMessages.ORDER_CANCELLATION_REQUESTED,
                TradingMessages.SCHEMA_VERSION, TradingMessages.MATCHING_COMMANDS, request.getSymbol(),
                sequence, request.getCancellationId(), occurredAt, payload);
    }
}
