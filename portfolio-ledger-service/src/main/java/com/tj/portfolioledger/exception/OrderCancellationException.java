package com.tj.portfolioledger.exception;

import com.tj.portfolioledger.dto.response.OrderCancellationResponses.CancellationResponse;
import lombok.Getter;

@Getter
public class OrderCancellationException extends RuntimeException {
    public enum Reason { NOT_FOUND, IDEMPOTENCY_CONFLICT, REQUEST_REJECTED, NOT_ENABLED }

    private final Reason reason;
    private final CancellationResponse result;

    public OrderCancellationException(Reason reason) {
        this(reason, null);
    }

    public OrderCancellationException(Reason reason, CancellationResponse result) {
        super(reason.name());
        this.reason = reason;
        this.result = result;
    }
}
