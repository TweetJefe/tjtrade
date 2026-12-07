package com.tj.portfolioledger.dto.request;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;
import java.util.UUID;

public final class WalletOperationRequests {

    private WalletOperationRequests() {
    }

    public record FundsRequest(
            @NotNull
            @Schema(description = "Client-generated stable identity; reuse it when retrying the same operation", format = "uuid", requiredMode = Schema.RequiredMode.REQUIRED)
            UUID operationId,
            @NotNull
            @DecimalMin(value = "0", inclusive = false)
            @Digits(integer = 20, fraction = 8)
            @Schema(description = "Positive amount with at most 8 fractional digits; no implicit rounding", type = "string", example = "10.25000000", requiredMode = Schema.RequiredMode.REQUIRED)
            BigDecimal amount
    ) {
    }
}
