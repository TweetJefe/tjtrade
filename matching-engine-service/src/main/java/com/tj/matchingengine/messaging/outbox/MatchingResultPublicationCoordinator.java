package com.tj.matchingengine.messaging.outbox;

import com.tj.matchingengine.repository.MatchingResultOutboxRepository;
import com.tj.messaging.TradingDecimalRules;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class MatchingResultPublicationCoordinator {

    private final MatchingResultOutboxRepository repository;

    @Transactional(propagation = Propagation.REQUIRES_NEW, isolation = Isolation.READ_COMMITTED,
            timeout = 10, rollbackFor = Exception.class)
    public boolean tryRun(String symbol, MatchingResultPublication.Work work) throws Exception {
        TradingDecimalRules.requireSymbol(symbol);

        if (work == null) {
            throw new IllegalArgumentException("Publication work is required");
        }

        var cursor = repository.tryLock(symbol);

        if (cursor.isEmpty()) {
            return false;
        }

        work.execute(cursor.get());

        return true;
    }
}
