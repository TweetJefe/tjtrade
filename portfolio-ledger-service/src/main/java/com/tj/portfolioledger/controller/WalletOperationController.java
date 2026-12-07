package com.tj.portfolioledger.controller;

import com.tj.portfolioledger.command.WalletOperationCommands.DepositFundsCommand;
import com.tj.portfolioledger.command.WalletOperationCommands.WithdrawFundsCommand;
import com.tj.portfolioledger.dto.request.WalletOperationRequests.FundsRequest;
import com.tj.portfolioledger.dto.response.WalletOperationResponses.OperationResponse;
import com.tj.portfolioledger.service.WalletOperationService;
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
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping(value = "/api/v1/wallets/{walletId}", produces = MediaType.APPLICATION_JSON_VALUE)
@RequiredArgsConstructor
@Tag(name = "Simulated wallet funding", description = "Explicitly enabled simulator; authenticated users can add or remove simulated funds from their own wallets")
@SecurityRequirement(name = "walletBearer")
@ApiResponses({
        @ApiResponse(responseCode = "200", description = "Persisted outcome, including business rejections; retry returns the original snapshot", content = @Content(schema = @Schema(implementation = OperationResponse.class))),
        @ApiResponse(responseCode = "400", description = "Invalid identity, amount or request body", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
        @ApiResponse(responseCode = "401", description = "Bearer token is missing or invalid", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
        @ApiResponse(responseCode = "404", description = "Owned wallet was not found", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
        @ApiResponse(responseCode = "409", description = "Operation identity was used with different parameters or database integrity conflict", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
        @ApiResponse(responseCode = "500", description = "Unexpected wallet operation failure", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class))),
        @ApiResponse(responseCode = "503", description = "Simulator is disabled or storage is unavailable", content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class)))
})
public class WalletOperationController {

    private final WalletOperationService service;

    @PostMapping(value = "/simulated-deposits", consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(operationId = "simulateWalletDeposit", summary = "Simulate an idempotent deposit", description = "Credits available funds only. Requires tjtrade.wallet.simulator-enabled=true. The operation identity is globally unique.")
    @io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "Stable operation identity and positive exact amount; initiator is taken from JWT", content = @Content(schema = @Schema(implementation = FundsRequest.class)))
    public ResponseEntity<OperationResponse> deposit(
            @Parameter(description = "Owned wallet identity", required = true, schema = @Schema(type = "string", format = "uuid")) @PathVariable UUID walletId,
            @Parameter(hidden = true) @AuthenticationPrincipal Jwt jwt,
            @Valid @RequestBody FundsRequest request) {
        var result = service.deposit(new DepositFundsCommand(request.operationId(), walletId, request.amount(), UUID.fromString(jwt.getSubject())));

        return ResponseEntity.ok(result);
    }

    @PostMapping(value = "/simulated-withdrawals", consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(operationId = "simulateWalletWithdrawal", summary = "Simulate an idempotent withdrawal", description = "Debits available funds only. Locked funds remain reserved. Insufficient funds is persisted, so funding and retrying the same identity returns the original rejection.")
    @io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, description = "Stable operation identity and positive exact amount; initiator is taken from JWT", content = @Content(schema = @Schema(implementation = FundsRequest.class)))
    public ResponseEntity<OperationResponse> withdraw(
            @Parameter(description = "Owned wallet identity", required = true, schema = @Schema(type = "string", format = "uuid")) @PathVariable UUID walletId,
            @Parameter(hidden = true) @AuthenticationPrincipal Jwt jwt,
            @Valid @RequestBody FundsRequest request) {
        var result = service.withdraw(new WithdrawFundsCommand(request.operationId(), walletId, request.amount(), UUID.fromString(jwt.getSubject())));

        return ResponseEntity.ok(result);
    }
}
