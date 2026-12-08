package com.tj.matchingengine.messaging.outbox;

import com.tj.matchingengine.repository.MatchingResultOutboxRepository;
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
@ConditionalOnProperty(name = "tjtrade.matching.outbox.enabled", havingValue = "true", matchIfMissing = true)
public class MatchingResultOutboxScheduler {

    private final MatchingResultOutboxRepository repository;
    private final MatchingResultOutboxPublisher publisher;
    private final Clock clock;
    private final ConcurrentHashMap<String, Retry> retries = new ConcurrentHashMap<>();

    @Scheduled(fixedDelayString = "${tjtrade.matching.outbox.poll-delay-ms:250}")
    public void publishPendingResults() {
        for (String symbol : repository.pendingMarkets(100)) {
            Retry retry = retries.get(symbol);

            if (retry != null && clock.instant().isBefore(retry.nextAttemptAt())) {
                continue;
            }

            try {
                publisher.publishNext(symbol);
                retries.remove(symbol);
            } catch (Exception exception) {
                int attempt = retry == null ? 1 : Math.min(retry.attempt() + 1, 6);
                long delaySeconds = Math.min(1L << (attempt - 1), 30L);
                retries.put(symbol, new Retry(attempt, clock.instant().plusSeconds(delaySeconds)));
                log.error("Matching result publication failed for market {}; retry in {} seconds", symbol, delaySeconds, exception);
            }
        }
    }

    private record Retry(
            int attempt,
            Instant nextAttemptAt
    ) {
    }
}
