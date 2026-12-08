package com.tj.portfolioledger.service;

import com.tj.portfolioledger.repository.SettlementRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(name = "tjtrade.matching.settlement.worker-enabled", havingValue = "true", matchIfMissing = true)
public class SettlementScheduler {

    private final SettlementRepository repository;
    private final SettlementService service;
    private final Clock clock;
    private final ConcurrentHashMap<String, Retry> retries = new ConcurrentHashMap<>();

    @Scheduled(fixedDelayString = "${tjtrade.matching.settlement.poll-delay-ms:250}")
    public void applyPending() {
        for (String symbol : repository.pendingMarkets()) {
            Retry previous = retries.get(symbol);

            if (previous != null && clock.instant().isBefore(previous.nextAttemptAt())) {
                continue;
            }

            try {
                service.applyNext(symbol);
                retries.remove(symbol);
            } catch (Exception failure) {
                int attempt = previous == null ? 1 : Math.min(previous.attempt() + 1, 6);
                long delay = Math.min(1L << (attempt - 1), 30L);
                retries.put(symbol, new Retry(attempt, clock.instant().plusSeconds(delay)));
                log.error("Settlement failed for market {}; retry in {} seconds", symbol, delay, failure);
            }
        }
    }

    private record Retry(
            int attempt,
            Instant nextAttemptAt
    ) {
    }
}
