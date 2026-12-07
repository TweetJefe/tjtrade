package com.tj.user.service;

import com.tj.common.dto.AccountDTO;
import com.tj.common.event.TradeExecutedEvent;
import com.tj.user.dto.CreateAccountRequest;

import java.math.BigDecimal;
import java.util.UUID;

public interface AccountService {
    AccountDTO createAccount(CreateAccountRequest request);

    BigDecimal getBalanceByCurrency(UUID userId, String currency);

    BigDecimal getBalanceByAccountId(UUID accountId);

    void unreserveFunds(UUID userId, String currency, BigDecimal amount);

    void settleTrade(TradeExecutedEvent event);

    void reserveFunds(UUID userId, String currency, BigDecimal amount);
}
