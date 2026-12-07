package com.tj.portfolioledger.controller;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/accounts")
@io.swagger.v3.oas.annotations.security.SecurityRequirement(name = "walletBearer")
@Tag(name = "Retired account API", description = "Legacy account IDs and balances have been replaced by the authenticated ledger wallet API")
public class RetiredAccountController {

    @RequestMapping({"", "/**"})
    @Operation(operationId = "retiredLedgerAccountApi", summary = "Legacy account API retired", deprecated = true,
            description = "Use /api/v1/wallets for creation and reads, and wallet-scoped simulated funding routes. Account IDs are not wallet aliases.")
    @ApiResponse(responseCode = "410", description = "Financial requests must use the ledger wallet API",
            content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class)))
    @ApiResponse(responseCode = "401", description = "Bearer token is missing or invalid",
            content = @Content(mediaType = "application/problem+json", schema = @Schema(implementation = ProblemDetail.class)))
    public ResponseEntity<ProblemDetail> retired() {
        var problem = ProblemDetail.forStatusAndDetail(HttpStatus.GONE,
                "Use /api/v1/wallets for all wallet creation, balance reads, deposits and withdrawals. Account IDs are not wallet IDs.");
        problem.setTitle("Legacy account API retired");
        problem.setProperty("replacement", "/api/v1/wallets");

        return ResponseEntity.status(HttpStatus.GONE)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(problem);
    }
}
