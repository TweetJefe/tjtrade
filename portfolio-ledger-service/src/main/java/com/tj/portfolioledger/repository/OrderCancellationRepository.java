package com.tj.portfolioledger.repository;

import com.tj.portfolioledger.dto.response.OrderCancellationResponses.*;
import com.tj.portfolioledger.jooq.tables.records.OrderCancellationRecord;
import com.tj.portfolioledger.jooq.tables.records.OrdersRecord;
import lombok.RequiredArgsConstructor;
import org.jooq.DSLContext;
import org.springframework.stereotype.Repository;
import java.util.Optional;
import java.util.UUID;

import static com.tj.portfolioledger.jooq.Tables.*;

@Repository
@RequiredArgsConstructor
public class OrderCancellationRepository {
    private final DSLContext dsl;

    public Optional<OrdersRecord> lockOwnedOrder(UUID userId, UUID orderId) {
        return dsl.selectFrom(ORDERS)
                .where(ORDERS.ID.eq(orderId))
                .and(ORDERS.USER_ID.eq(userId))
                .forUpdate()
                .fetchOptional();
    }

    public Optional<OrderCancellationRecord> findById(UUID cancellationId) {
        return dsl.selectFrom(ORDER_CANCELLATION)
                .where(ORDER_CANCELLATION.CANCELLATION_ID.eq(cancellationId))
                .fetchOptional();
    }

    public Optional<CancellationResponse> findOwned(UUID userId, UUID orderId, UUID cancellationId) {
        return dsl.select(ORDER_CANCELLATION.fields())
                .from(ORDER_CANCELLATION)
                .join(ORDERS)
                .on(ORDERS.ID.eq(ORDER_CANCELLATION.ORDER_ID))
                .where(ORDER_CANCELLATION.CANCELLATION_ID.eq(cancellationId))
                .and(ORDER_CANCELLATION.ORDER_ID.eq(orderId))
                .and(ORDER_CANCELLATION.USER_ID.eq(userId))
                .and(ORDERS.USER_ID.eq(userId))
                .fetchOptional(record -> response(record.into(ORDER_CANCELLATION)));
    }

    public boolean hasPendingRequest(UUID orderId) {
        return dsl.fetchExists(dsl.selectOne()
                .from(ORDER_CANCELLATION)
                .where(ORDER_CANCELLATION.ORDER_ID.eq(orderId))
                .and(ORDER_CANCELLATION.STATUS.eq(CancellationStatus.REQUESTED.name())));
    }

    public boolean insertIfAbsent(UUID cancellationId, OrdersRecord order, RejectionReason reason) {
        return dsl.insertInto(ORDER_CANCELLATION)
                .set(ORDER_CANCELLATION.CANCELLATION_ID, cancellationId)
                .set(ORDER_CANCELLATION.ORDER_ID, order.getId())
                .set(ORDER_CANCELLATION.USER_ID, order.getUserId())
                .set(ORDER_CANCELLATION.SYMBOL, order.getSymbol())
                .set(ORDER_CANCELLATION.STATUS, reason == null ? CancellationStatus.REQUESTED.name() : CancellationStatus.REJECTED.name())
                .set(ORDER_CANCELLATION.REASON, reason == null ? null : reason.name())
                .onConflict(ORDER_CANCELLATION.CANCELLATION_ID)
                .doNothing()
                .execute() == 1;
    }

    public CancellationResponse response(OrderCancellationRecord record) {
        return new CancellationResponse(record.getCancellationId(), record.getOrderId(),
                CancellationStatus.valueOf(record.getStatus()),
                record.getReason() == null ? null : RejectionReason.valueOf(record.getReason()), record.getRequestedAt());
    }
}
