package com.tj.portfolioledger.command;

import java.math.BigDecimal;
import java.util.UUID;

public final class WalletOperationCommands {

    private WalletOperationCommands() {
    }

    public record DepositFundsCommand(
            UUID operationId,
            UUID walletId,
            BigDecimal amount,
            UUID initiatorId
    ) {
    }

    public record WithdrawFundsCommand(
            UUID operationId,
            UUID walletId,
            BigDecimal amount,
            UUID initiatorId
    ) {
    }
}
