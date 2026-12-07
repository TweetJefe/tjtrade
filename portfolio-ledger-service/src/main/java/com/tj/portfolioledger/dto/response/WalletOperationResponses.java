package com.tj.portfolioledger.dto.response;

import com.tj.portfolioledger.enums.WalletOperationOutcome;
import com.tj.portfolioledger.enums.WalletOperationType;
import com.tj.portfolioledger.serialization.WalletAmountSerializer;
import io.swagger.v3.oas.annotations.media.Schema;
import tools.jackson.databind.annotation.JsonSerialize;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.UUID;

public final class WalletOperationResponses {

    private WalletOperationResponses() {
    }

    @Schema(description = "Persisted simulator operation result; the wallet is a historical snapshot")
    public record OperationResponse(
            @Schema(description = "Stable financial operation identity", format = "uuid")
            UUID operationId,
            @Schema(description = "Authenticated initiator", format = "uuid")
            UUID initiatorId,
            @Schema(description = "Funds operation type")
            WalletOperationType type,
            @JsonSerialize(using = WalletAmountSerializer.class)
            @Schema(description = "Requested amount as an exact decimal string", type = "string", example = "10.25000000")
            BigDecimal amount,
            @Schema(description = "APPLIED or a persisted business rejection; every outcome is returned unchanged on retry")
            WalletOperationOutcome outcome,
            @Schema(description = "Balances immediately after this operation, including for rejected operations")
            WalletResponses.WalletResponse wallet,
            @Schema(description = "Time when the result was recorded", type = "string", format = "date-time")
            OffsetDateTime completedAt
    ) {
    }
}
