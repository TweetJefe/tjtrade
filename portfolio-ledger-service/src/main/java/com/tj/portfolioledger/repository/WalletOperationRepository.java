package com.tj.portfolioledger.repository;

import com.tj.portfolioledger.dto.response.WalletOperationResponses.OperationResponse;
import com.tj.portfolioledger.dto.response.WalletResponses.WalletResponse;
import com.tj.portfolioledger.enums.WalletOperationOutcome;
import com.tj.portfolioledger.enums.WalletOperationType;
import com.tj.portfolioledger.jooq.tables.records.WalletOperationRecord;
import lombok.RequiredArgsConstructor;
import org.jooq.DSLContext;
import org.jooq.impl.DSL;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

import static com.tj.portfolioledger.jooq.Tables.WALLET_OPERATION;

@Repository
@RequiredArgsConstructor
public class WalletOperationRepository {

    private final DSLContext dsl;

    public boolean insertIfAbsent(UUID operationId, UUID initiatorId, WalletResponse wallet,
            WalletOperationType type, BigDecimal amount) {
        return dsl.insertInto(WALLET_OPERATION)
                .set(WALLET_OPERATION.OPERATION_ID, operationId)
                .set(WALLET_OPERATION.WALLET_ID, wallet.walletId())
                .set(WALLET_OPERATION.INITIATOR_ID, initiatorId)
                .set(WALLET_OPERATION.SOURCE_KIND, "SIMULATOR_USER")
                .set(WALLET_OPERATION.OPERATION_TYPE, type.name())
                .set(WALLET_OPERATION.CURRENCY, wallet.currency())
                .set(WALLET_OPERATION.AMOUNT, amount)
                .onConflict(WALLET_OPERATION.OPERATION_ID)
                .doNothing()
                .execute() == 1;
    }

    public WalletOperationRecord find(UUID operationId) {
        return dsl.selectFrom(WALLET_OPERATION)
                .where(WALLET_OPERATION.OPERATION_ID.eq(operationId))
                .fetchSingle();
    }

    public boolean ownerIsActive(UUID userId) {
        // The current deployment shares the users schema. This lock serializes status changes with funding.
        var status = DSL.field(DSL.name("status"), String.class);
        String current = dsl.select(status)
                .from(DSL.table(DSL.name("users")))
                .where(DSL.field(DSL.name("id"), UUID.class).eq(userId))
                .forShare()
                .fetchOne(status);

        return "ACTIVE".equals(current);
    }

    public OperationResponse complete(UUID operationId, WalletOperationOutcome outcome, WalletResponse wallet) {
        var completed = dsl.update(WALLET_OPERATION)
                .set(WALLET_OPERATION.OUTCOME, outcome.name())
                .set(WALLET_OPERATION.AVAILABLE_AFTER, wallet.available())
                .set(WALLET_OPERATION.LOCKED_AFTER, wallet.locked())
                .set(WALLET_OPERATION.COMPLETED_AT, OffsetDateTime.now(ZoneOffset.UTC))
                .where(WALLET_OPERATION.OPERATION_ID.eq(operationId))
                .and(WALLET_OPERATION.OUTCOME.eq("PENDING"))
                .returning()
                .fetchSingle();

        return response(completed);
    }

    public OperationResponse response(WalletOperationRecord record) {
        if ("PENDING".equals(record.getOutcome())) {
            throw new IllegalStateException("A committed wallet operation has no result");
        }

        return new OperationResponse(record.getOperationId(), record.getInitiatorId(),
                WalletOperationType.valueOf(record.getOperationType()), record.getAmount(),
                WalletOperationOutcome.valueOf(record.getOutcome()),
                new WalletResponse(record.getWalletId(), record.getInitiatorId(), record.getCurrency(),
                        record.getAvailableAfter(), record.getLockedAfter()), record.getCompletedAt());
    }
}
