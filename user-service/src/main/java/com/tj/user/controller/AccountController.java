package com.tj.user.controller;

import com.tj.common.dto.AccountDTO;
import com.tj.user.dto.CreateAccountRequest;
import com.tj.user.service.AccountService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/accounts")
@RequiredArgsConstructor
public class AccountController {
    private final AccountService accountService;

    @PostMapping("")
    public ResponseEntity<AccountDTO> createAccount(@RequestBody CreateAccountRequest request){
        AccountDTO newAccount = accountService.createAccount(request);
        return ResponseEntity.status(HttpStatus.CREATED).body(newAccount);
    }

    @GetMapping("/user/{userId}/balance") //for market
    public ResponseEntity<BigDecimal> getBalanceByIdAndCurrency(
            @PathVariable UUID userId,
            @RequestParam String currency
            ){
        BigDecimal balance = accountService.getBalanceByCurrency(userId, currency);
        return ResponseEntity.ok(balance);
    }

    @GetMapping("/{accountId}/balance")//for user
    public ResponseEntity<BigDecimal> getBalanceByAccountId(
            @PathVariable UUID accountId
    ){
        BigDecimal balance = accountService.getBalanceByAccountId(accountId);
        return ResponseEntity.ok(balance);
    }

    @PatchMapping({"/{accountId}/deposit", "/{accountId}/withdraw"})
    public ResponseEntity<ProblemDetail> retiredFunding(@PathVariable UUID accountId) {
        var problem = ProblemDetail.forStatusAndDetail(HttpStatus.GONE,
                "Account funding has moved to the ledger wallet simulator API. Use a wallet ID and a stable operation ID.");
        problem.setTitle("Legacy account funding retired");

        return ResponseEntity.status(HttpStatus.GONE)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON)
                .body(problem);
    }
}
