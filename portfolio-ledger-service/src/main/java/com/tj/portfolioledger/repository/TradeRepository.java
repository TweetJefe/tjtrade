package com.tj.portfolioledger.repository;

import com.tj.common.dto.TradeDTO;
import lombok.RequiredArgsConstructor;
import org.jooq.DSLContext;
import org.springframework.stereotype.Repository;
import java.util.List;
import java.util.UUID;

import static com.tj.portfolioledger.jooq.Tables.TRADES;

@Repository
@RequiredArgsConstructor
public class TradeRepository {
    private final DSLContext dsl;

    public List<TradeDTO> getTradesByUserId(UUID userId){
        return dsl.selectFrom(TRADES)
                .where(TRADES.BUY_ORDER_ID.eq(userId)).or(TRADES.SELL_ORDER_ID.eq(userId))
                .fetch()
                .map(record -> TradeDTO.builder()
                        .id(record.getId())
                        .buyOrderId(record.getBuyOrderId())
                        .sellOrderId(record.getSellOrderId())
                        .symbol(record.getSymbol())
                        .price(record.getPrice())
                        .quantity(record.getQuantity())
                        .executedAt(record.getExecutedAt().toInstant())
                        .build()
                );
    }
}
