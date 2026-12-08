package com.tj.matchingengine.messaging.outbox;

import com.tj.matchingengine.repository.MatchingResultOutboxRepository;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.util.List;

import static org.mockito.Mockito.*;

class MatchingResultOutboxSchedulerTest {

    @Test
    void failuresBackOffWithoutBlockingOtherMarketsAndSuccessResetsTheDelay() throws Exception {
        var repository = mock(MatchingResultOutboxRepository.class);
        var publisher = mock(MatchingResultOutboxPublisher.class);
        var clock = mock(Clock.class);
        Instant start = Instant.parse("2026-12-08T12:00:00Z");
        when(clock.instant()).thenReturn(start);
        when(repository.pendingMarkets(100)).thenReturn(List.of("BTC_USDT", "ETH_USDT"));
        when(publisher.publishNext("BTC_USDT")).thenThrow(new IllegalStateException("Kafka unavailable"))
                .thenReturn(true).thenThrow(new IllegalStateException("Kafka unavailable"));
        var scheduler = new MatchingResultOutboxScheduler(repository, publisher, clock);
        scheduler.publishPendingResults();
        scheduler.publishPendingResults();
        verify(publisher, times(1)).publishNext("BTC_USDT");
        verify(publisher, times(2)).publishNext("ETH_USDT");
        when(clock.instant()).thenReturn(start.plusSeconds(1));
        scheduler.publishPendingResults();
        scheduler.publishPendingResults();
        verify(publisher, times(3)).publishNext("BTC_USDT");
        when(clock.instant()).thenReturn(start.plusSeconds(2));
        scheduler.publishPendingResults();
        verify(publisher, times(4)).publishNext("BTC_USDT");
    }

    @Test
    void repeatedFailuresUseABoundedDelayAndAreNotDropped() throws Exception {
        var repository = mock(MatchingResultOutboxRepository.class);
        var publisher = mock(MatchingResultOutboxPublisher.class);
        var clock = mock(Clock.class);
        when(repository.pendingMarkets(100)).thenReturn(List.of("BTC_USDT"));
        when(publisher.publishNext("BTC_USDT")).thenThrow(new IllegalStateException("Kafka unavailable"));
        var scheduler = new MatchingResultOutboxScheduler(repository, publisher, clock);
        Instant now = Instant.parse("2026-12-08T12:00:00Z");

        for (int delay : new int[]{1, 2, 4, 8, 16, 30, 30}) {
            when(clock.instant()).thenReturn(now);
            scheduler.publishPendingResults();
            when(clock.instant()).thenReturn(now.plusMillis(100));
            scheduler.publishPendingResults();
            now = now.plusSeconds(delay);
        }

        verify(publisher, times(7)).publishNext("BTC_USDT");
    }
}
