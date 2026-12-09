package com.tj.portfolioledger.dto.request;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import java.util.UUID;

public final class OrderCancellationRequests {
    private OrderCancellationRequests() {
    }

    public record CancelOrderRequest(
            @NotNull
            @Schema(description = "Client-generated stable cancellation identity; reuse it when retrying", format = "uuid", example = "b9c69373-f0b0-4224-9f31-273e2254ea97", requiredMode = Schema.RequiredMode.REQUIRED)
            UUID cancellationId
    ) {
    }
}
