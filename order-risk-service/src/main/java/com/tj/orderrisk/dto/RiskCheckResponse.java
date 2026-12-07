package com.tj.orderrisk.dto;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class RiskCheckResponse {
    @Schema(description = "Stable order identity")
    private java.util.UUID orderId;
    @Schema(description = "Admission result such as ACCEPTED, ALREADY_ACCEPTED, REJECTED or RATE_LIMITED")
    private String outcome;
    @Schema(description = "Whether the ledger has accepted this order")
    private boolean approved;
    @Schema(description = "Rejection description when approval is false")
    private String rejectReason;
}
