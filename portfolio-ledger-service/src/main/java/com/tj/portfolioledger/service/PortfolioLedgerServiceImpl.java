package com.tj.portfolioledger.service;

import com.tj.common.dto.OrderDTO;
import com.tj.common.dto.TradeDTO;
import com.tj.portfolioledger.dto.PortfolioDTO;
import com.tj.portfolioledger.dto.TradeHistoryDTO;
import com.tj.portfolioledger.repository.OrderRepository;
import com.tj.portfolioledger.repository.TradeRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class PortfolioLedgerServiceImpl implements PortfolioLedgerService {
    private final OrderRepository orderRepository;
    private final TradeRepository tradeRepository;

    @Override
    public PortfolioDTO getUserPortfolio(UUID userId) {
        return null;
    }

    @Override
    public TradeHistoryDTO getTradeHistory(UUID userId) {
        return null;
    }

    @Override
    public List<OrderDTO> getOrdersByUserId(UUID userId) {
        return orderRepository.getOrdersByUserId(userId);
    }

    @Override
    public List<TradeDTO> getTradesByUserId(UUID userId) {
        return tradeRepository.getTradesByUserId(userId);
    }
}
