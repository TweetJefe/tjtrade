package com.tj.orderrisk.controller;

import com.tj.orderrisk.dto.RiskCheckRequest;
import com.tj.orderrisk.dto.RiskCheckResponse;
import com.tj.orderrisk.service.OrderRiskService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/risk")
@RequiredArgsConstructor
@Tag(name = "Order admission", description = "Authenticated order admission backed by atomic ledger reservation")
@SecurityRequirement(name = "riskBearer")
public class OrderRiskController {

    private final OrderRiskService orderRiskService;

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    @Operation(operationId = "acceptAuthenticatedOrder", summary = "Accept an order and reserve ledger funds",
            description = "Owner is the verified JWT subject. Optional userId must match it. Retry an uncertain result with the same orderId and parameters.")
    @io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "LIMIT order with a stable orderId; userId can be omitted", content = @Content(schema = @Schema(implementation = RiskCheckRequest.class)))
    @ApiResponses({
            @ApiResponse(responseCode = "200", description = "Accepted or already accepted", content = @Content(schema = @Schema(implementation = RiskCheckResponse.class))),
            @ApiResponse(responseCode = "400", description = "Invalid command or business rejection", content = {
                    @Content(mediaType = "application/json", schema = @Schema(implementation = RiskCheckResponse.class)),
                    @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))
            }),
            @ApiResponse(responseCode = "401", description = "Bearer token is missing or invalid", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
            @ApiResponse(responseCode = "403", description = "Command userId differs from JWT subject", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
            @ApiResponse(responseCode = "409", description = "Order identity conflicts with persisted parameters", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
            @ApiResponse(responseCode = "429", description = "User request rate exceeded", content = @Content(schema = @Schema(implementation = RiskCheckResponse.class))),
            @ApiResponse(responseCode = "503", description = "Admission outcome is unknown; retry the same command", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class)))
    })
    public ResponseEntity<RiskCheckResponse> placeOrder(
            @Valid @RequestBody RiskCheckRequest request,
            @Parameter(hidden = true) @AuthenticationPrincipal Jwt jwt
    ) {
        UUID userId = UUID.fromString(jwt.getSubject());
        if (request.getUserId() != null && !request.getUserId().equals(userId)) {
            throw new AccessDeniedException("Order user must match the authenticated subject");
        }
        request.setUserId(userId);
        RiskCheckResponse response = orderRiskService.validateOrderRisk(request);

        if (response.isApproved()) {
            return ResponseEntity.ok(response);
        }

        return ResponseEntity.status("RATE_LIMITED".equals(response.getOutcome())
                ? HttpStatus.TOO_MANY_REQUESTS : HttpStatus.BAD_REQUEST).body(response);
    }
}
