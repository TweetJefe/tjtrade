package com.tj.portfolioledger.controller;

import com.tj.portfolioledger.dto.request.OrderCancellationRequests.CancelOrderRequest;
import com.tj.portfolioledger.dto.response.OrderCancellationResponses.*;
import com.tj.portfolioledger.exception.OrderCancellationException;
import com.tj.portfolioledger.service.OrderCancellationService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.*;
import java.net.URI;
import java.util.UUID;

@RestController
@RequestMapping(value = "/api/v1/orders/{orderId}/cancellations", produces = MediaType.APPLICATION_JSON_VALUE)
@Tag(name = "Order cancellation requests", description = "Authenticated cancellation requests with matching confirmation and atomic reserve release")
@SecurityRequirement(name = "walletBearer")
@ApiResponses({
        @ApiResponse(responseCode = "400", description = "Invalid identity or request body", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
        @ApiResponse(responseCode = "401", description = "Bearer token is missing or invalid", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
        @ApiResponse(responseCode = "404", description = "Owned order or cancellation request was not found", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
        @ApiResponse(responseCode = "409", description = "Identity conflict or persisted business rejection", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
        @ApiResponse(responseCode = "500", description = "Unexpected cancellation request failure", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
        @ApiResponse(responseCode = "503", description = "Cancellation processing is disabled or storage is unavailable", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class)))
})
public class OrderCancellationController {
    private final OrderCancellationService service;
    private final boolean enabled;

    public OrderCancellationController(OrderCancellationService service,
            @Value("${tjtrade.cancellation.enabled:false}") boolean enabled) {
        this.service = service;
        this.enabled = enabled;
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(operationId = "requestOrderCancellation", summary = "Record an idempotent cancellation request", description = "Owner comes from verified JWT. REQUESTED does not cancel the order or release funds. Retry the same cancellationId to retrieve the original outcome.")
    @ApiResponse(responseCode = "202", description = "Request recorded; read its status for confirmation of cancellation settlement", content = @Content(schema = @Schema(implementation = CancellationResponse.class)))
    @io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "Client-generated identity for this cancellation intent; owner is taken from JWT", content = @Content(schema = @Schema(implementation = CancelOrderRequest.class)))
    public ResponseEntity<CancellationResponse> request(
            @Parameter(description = "Owned order identity", required = true) @PathVariable UUID orderId,
            @Parameter(hidden = true) @AuthenticationPrincipal Jwt jwt,
            @Valid @RequestBody CancelOrderRequest request) {
        if (!enabled) {
            throw new OrderCancellationException(OrderCancellationException.Reason.NOT_ENABLED);
        }
        var result = service.request(UUID.fromString(jwt.getSubject()), orderId, request.cancellationId());

        // Reject after the service transaction has committed so retry preserves the original rejection.
        if (result.status() == CancellationStatus.REJECTED) {
            throw new OrderCancellationException(OrderCancellationException.Reason.REQUEST_REJECTED, result);
        }

        return ResponseEntity.accepted()
                .location(URI.create("/api/v1/orders/" + orderId + "/cancellations/" + result.cancellationId()))
                .body(result);
    }

    @GetMapping("/{cancellationId}")
    @Operation(operationId = "getOrderCancellationRequest", summary = "Read an owned cancellation request", description = "Returns the stored request outcome, not the current matching or execution status of the order.")
    @ApiResponse(responseCode = "200", description = "Stored cancellation request", content = @Content(schema = @Schema(implementation = CancellationResponse.class)))
    public ResponseEntity<CancellationResponse> find(
            @Parameter(description = "Owned order identity", required = true) @PathVariable UUID orderId,
            @Parameter(description = "Cancellation identity", required = true) @PathVariable UUID cancellationId,
            @Parameter(hidden = true) @AuthenticationPrincipal Jwt jwt) {
        return ResponseEntity.ok(service.find(UUID.fromString(jwt.getSubject()), orderId, cancellationId));
    }
}
