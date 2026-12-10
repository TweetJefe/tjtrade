package com.tj.portfolioledger.service;

import com.tj.portfolioledger.dto.response.OrderCancellationResponses.*;
import com.tj.portfolioledger.exception.OrderCancellationException;
import com.tj.portfolioledger.messaging.outbox.OrderCancellationOutboxWriter;
import com.tj.portfolioledger.repository.OrderCancellationRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import java.util.UUID;

import static com.tj.portfolioledger.exception.OrderCancellationException.Reason.*;

@Service
@RequiredArgsConstructor
public class OrderCancellationService {
    private final OrderCancellationRepository repository;
    private final OrderCancellationOutboxWriter outbox;

    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 15)
    public CancellationResponse request(UUID userId, UUID orderId, UUID cancellationId) {
        requireIds(userId, orderId, cancellationId);
        // The same order lock is used by settlement. No financial or matching state is changed here.
        var order = repository.lockOwnedOrder(userId, orderId)
                .orElseThrow(() -> new OrderCancellationException(NOT_FOUND));
        var existing = repository.findById(cancellationId);

        if (existing.isEmpty()) {
            RejectionReason reason = switch (order.getStatus()) {
                case "NEW", "PARTIALLY_FILLED" -> repository.hasPendingRequest(orderId) ? RejectionReason.ALREADY_REQUESTED : null;
                case "FILLED" -> RejectionReason.ORDER_FILLED;
                case "CANCELLED" -> RejectionReason.ORDER_CANCELLED;
                case "REJECTED" -> RejectionReason.ORDER_REJECTED;
                default -> throw new IllegalStateException("Unsupported persisted order status");
            };

            // A concurrent request for another order can win this globally unique identity.
            repository.insertIfAbsent(cancellationId, order, reason);
        }

        var stored = repository.findById(cancellationId).orElseThrow();

        if (!stored.getUserId().equals(userId)) {
            throw new OrderCancellationException(NOT_FOUND);
        }

        if (!stored.getOrderId().equals(orderId)) {
            throw new OrderCancellationException(IDEMPOTENCY_CONFLICT);
        }

        if ("REQUESTED".equals(stored.getStatus())) {
            outbox.ensureRequested(stored);
        }

        return repository.response(stored);
    }

    @Transactional(readOnly = true, timeout = 15)
    public CancellationResponse find(UUID userId, UUID orderId, UUID cancellationId) {
        requireIds(userId, orderId, cancellationId);

        return repository.findOwned(userId, orderId, cancellationId)
                .orElseThrow(() -> new OrderCancellationException(NOT_FOUND));
    }

    private void requireIds(UUID userId, UUID orderId, UUID cancellationId) {
        if (userId == null || orderId == null || cancellationId == null) {
            throw new IllegalArgumentException("User, order and cancellation identities are required");
        }
    }
}
