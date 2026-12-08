package com.tj.portfolioledger.service;

import com.tj.portfolioledger.repository.SettlementRepository;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.util.List;

import static org.mockito.Mockito.*;

class SettlementSchedulerTest {

    @Test
    void failingMarketBacksOffWhileAnotherMarketContinuesAndRecoveryResetsRetry() {
        var repository = mock(SettlementRepository.class);
        var service = mock(SettlementService.class);
        var clock = mock(Clock.class);
        Instant start = Instant.parse("2026-12-08T12:00:00Z");
        when(repository.pendingMarkets()).thenReturn(List.of("BTC_USDT", "ETH_USDT"));
        when(clock.instant()).thenReturn(start);
        when(service.applyNext("BTC_USDT")).thenThrow(new IllegalStateException("Reservation mismatch"))
                .thenReturn(true).thenThrow(new IllegalStateException("Reservation mismatch"));
        var scheduler = new SettlementScheduler(repository, service, clock);
        scheduler.applyPending();
        scheduler.applyPending();
        verify(service, times(1)).applyNext("BTC_USDT");
        verify(service, times(2)).applyNext("ETH_USDT");
        when(clock.instant()).thenReturn(start.plusSeconds(1));
        scheduler.applyPending();
        scheduler.applyPending();
        when(clock.instant()).thenReturn(start.plusSeconds(2));
        scheduler.applyPending();
        verify(service, times(4)).applyNext("BTC_USDT");
    }
}
