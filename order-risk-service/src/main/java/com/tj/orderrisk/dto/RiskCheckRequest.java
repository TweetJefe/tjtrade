package com.tj.orderrisk.dto;

import com.tj.common.enums.OrderSide;
import com.tj.common.enums.OrderType;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.util.UUID;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class RiskCheckRequest {
    @NotNull
    @Schema(description = "Stable client-generated order identity reused on retry", format = "uuid", requiredMode = Schema.RequiredMode.REQUIRED)
    private UUID orderId;
    @Schema(description = "Optional compatibility field; when supplied it must equal the verified JWT subject", format = "uuid")
    private UUID userId;
    @NotNull
    @Size(max = 20)
    @Pattern(regexp = "[A-Z0-9]+_[A-Z0-9]+")
    @Schema(description = "Supported trading pair", example = "BTC_USDT", requiredMode = Schema.RequiredMode.REQUIRED)
    private String symbol;
    @NotNull
    @Schema(description = "BUY reserves quote funds; SELL reserves base funds", requiredMode = Schema.RequiredMode.REQUIRED)
    private OrderSide side;
    @NotNull
    @Schema(description = "Order type; current admission supports LIMIT", requiredMode = Schema.RequiredMode.REQUIRED)
    private OrderType type;
    @NotNull
    @Positive
    @Schema(description = "Positive limit price, a multiple of 0.01 and below 10000000000; off-grid values are rejected", example = "100", requiredMode = Schema.RequiredMode.REQUIRED)
    private BigDecimal price;
    @NotNull
    @Positive
    @Schema(description = "Positive base-asset quantity, a multiple of 0.000001 and below 10000000000; off-grid values are rejected", example = "2", requiredMode = Schema.RequiredMode.REQUIRED)
    private BigDecimal quantity;
}
