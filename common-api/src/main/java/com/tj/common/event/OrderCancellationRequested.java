package com.tj.common.event;

import java.time.Instant;
import java.util.UUID;

/** A cancellation command, not confirmation of cancellation or release of funds. */
public record OrderCancellationRequested(
        UUID cancellationId,
        UUID orderId,
        UUID userId,
        String symbol,
        Instant requestedAt
) {
}
