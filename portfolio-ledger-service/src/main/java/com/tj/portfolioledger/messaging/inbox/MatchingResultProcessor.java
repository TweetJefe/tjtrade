package com.tj.portfolioledger.messaging.inbox;

import com.tj.portfolioledger.service.SettlementService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class MatchingResultProcessor {

    private final MatchingResultInboxService inbox;
    private final SettlementService settlement;

    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 15)
    public void process(String key, String json) {
        var received = inbox.receive(key, json);
        settlement.applyEvent(received.eventId());
    }
}
