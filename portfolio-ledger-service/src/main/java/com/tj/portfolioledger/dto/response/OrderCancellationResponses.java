package com.tj.portfolioledger.dto.response;

import io.swagger.v3.oas.annotations.media.Schema;
import java.time.OffsetDateTime;
import java.util.UUID;

public final class OrderCancellationResponses {
    private OrderCancellationResponses() {
    }

    public enum CancellationStatus { REQUESTED, REJECTED }
    public enum RejectionReason { ORDER_FILLED, ORDER_CANCELLED, ORDER_REJECTED, ALREADY_REQUESTED }

    public record CancellationResponse(
            @Schema(description = "Stable cancellation identity", format = "uuid")
            UUID cancellationId,
            @Schema(description = "Owned order identity", format = "uuid")
            UUID orderId,
            @Schema(description = "REQUESTED records intent only; it does not confirm order cancellation")
            CancellationStatus status,
            @Schema(description = "Persisted rejection reason, absent for accepted requests")
            RejectionReason reason,
            @Schema(description = "Original database receipt timestamp; unchanged by retry", format = "date-time")
            OffsetDateTime requestedAt
    ) {
    }
}
