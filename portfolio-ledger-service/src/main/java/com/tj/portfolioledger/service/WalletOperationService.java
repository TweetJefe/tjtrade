package com.tj.portfolioledger.service;

import com.tj.portfolioledger.command.WalletOperationCommands.DepositFundsCommand;
import com.tj.portfolioledger.command.WalletOperationCommands.WithdrawFundsCommand;
import com.tj.portfolioledger.dto.response.WalletOperationResponses.OperationResponse;
import com.tj.portfolioledger.enums.WalletAsset;
import com.tj.portfolioledger.enums.WalletOperationOutcome;
import com.tj.portfolioledger.enums.WalletOperationType;
import com.tj.portfolioledger.exception.WalletException;
import com.tj.portfolioledger.exception.WalletOperationException;
import com.tj.portfolioledger.model.WalletAmounts;
import com.tj.portfolioledger.repository.WalletBalanceRepository;
import com.tj.portfolioledger.repository.WalletOperationRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

@Service
public class WalletOperationService {

    private final WalletBalanceRepository wallets;
    private final WalletOperationRepository operations;
    private final boolean simulatorEnabled;

    public WalletOperationService(WalletBalanceRepository wallets, WalletOperationRepository operations,
            @Value("${tjtrade.wallet.simulator-enabled:false}") boolean simulatorEnabled) {
        this.wallets = wallets;
        this.operations = operations;
        this.simulatorEnabled = simulatorEnabled;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 15)
    public OperationResponse deposit(DepositFundsCommand command) {
        if (command == null) {
            throw new IllegalArgumentException("Deposit command is required");
        }

        return execute(command.operationId(), command.walletId(), command.amount(), command.initiatorId(), WalletOperationType.DEPOSIT);
    }

    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 15)
    public OperationResponse withdraw(WithdrawFundsCommand command) {
        if (command == null) {
            throw new IllegalArgumentException("Withdrawal command is required");
        }

        return execute(command.operationId(), command.walletId(), command.amount(), command.initiatorId(), WalletOperationType.WITHDRAWAL);
    }

    private OperationResponse execute(UUID operationId, UUID walletId, BigDecimal amount, UUID initiatorId, WalletOperationType type) {
        if (!simulatorEnabled) {
            throw new WalletOperationException(WalletOperationException.Reason.SIMULATOR_DISABLED);
        }

        if (operationId == null || walletId == null || initiatorId == null) {
            throw new IllegalArgumentException("Operation, wallet and initiator identities are required");
        }

        var owned = wallets.findOwnedWallet(initiatorId, walletId)
                .orElseThrow(() -> new WalletException(WalletException.Reason.WALLET_NOT_FOUND));
        BigDecimal validated = WalletAmounts.requirePositive(WalletAsset.fromCode(owned.currency()), amount);

        // Lock the wallet before inserting its referencing operation to avoid concurrent FK lock upgrades.
        boolean active = operations.ownerIsActive(initiatorId);
        var before = wallets.findOwnedWalletForUpdate(initiatorId, walletId);

        if (!operations.insertIfAbsent(operationId, initiatorId, owned, type, validated)) {
            var existing = operations.find(operationId);
            boolean same = existing.getWalletId().equals(walletId)
                    && existing.getInitiatorId().equals(initiatorId)
                    && existing.getSourceKind().equals("SIMULATOR_USER")
                    && existing.getCurrency().equals(owned.currency())
                    && existing.getOperationType().equals(type.name())
                    && existing.getAmount().compareTo(validated) == 0;

            if (!same) {
                throw new WalletOperationException(WalletOperationException.Reason.IDEMPOTENCY_CONFLICT);
            }

            return operations.response(existing);
        }

        if (!active) {
            return operations.complete(operationId, WalletOperationOutcome.USER_NOT_ACTIVE, before);
        }

        var changed = type == WalletOperationType.DEPOSIT
                ? wallets.depositAvailable(walletId, validated)
                : wallets.withdrawAvailable(walletId, validated);

        if (changed.isPresent()) {
            return operations.complete(operationId, WalletOperationOutcome.APPLIED, changed.get());
        }

        var rejected = type == WalletOperationType.DEPOSIT
                ? WalletOperationOutcome.BALANCE_LIMIT_EXCEEDED : WalletOperationOutcome.INSUFFICIENT_FUNDS;

        return operations.complete(operationId, rejected, before);
    }
}
