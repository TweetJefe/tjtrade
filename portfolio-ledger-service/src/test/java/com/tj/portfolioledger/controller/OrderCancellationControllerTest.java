package com.tj.portfolioledger.controller;

import com.tj.portfolioledger.dto.request.OrderCancellationRequests.CancelOrderRequest;
import com.tj.portfolioledger.dto.response.OrderCancellationResponses.*;
import com.tj.portfolioledger.exception.OrderCancellationException;
import com.tj.portfolioledger.service.OrderCancellationService;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.security.oauth2.jwt.Jwt;

import java.time.OffsetDateTime;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class OrderCancellationControllerTest {
    private final OrderCancellationService service = mock(OrderCancellationService.class);
    private final UUID userId = UUID.randomUUID();
    private final UUID orderId = UUID.randomUUID();
    private final UUID cancellationId = UUID.randomUUID();
    private final Jwt jwt = Jwt.withTokenValue("fixture").header("alg", "HS256").subject(userId.toString()).build();

    @Test
    void disabledAdmissionReturns503WithoutCallingTheFinancialService() {
        var controller = new OrderCancellationController(service, false);
        var exception = assertThrows(OrderCancellationException.class,
                () -> controller.request(orderId, jwt, new CancelOrderRequest(cancellationId)));
        assertEquals(OrderCancellationException.Reason.NOT_ENABLED, exception.getReason());
        var response = new OrderCancellationExceptionHandler().cancellationFailure(exception);
        assertEquals(HttpStatus.SERVICE_UNAVAILABLE, response.getStatusCode());
        verifyNoInteractions(service);
    }

    @Test
    void enabledAdmissionPreservesVerifiedOwnerIdentityAndRequestReceipt() {
        var receipt = new CancellationResponse(cancellationId, orderId, CancellationStatus.REQUESTED, null, OffsetDateTime.now());
        when(service.request(userId, orderId, cancellationId)).thenReturn(receipt);
        var response = new OrderCancellationController(service, true).request(orderId, jwt, new CancelOrderRequest(cancellationId));
        assertEquals(HttpStatus.ACCEPTED, response.getStatusCode());
        assertEquals(receipt, response.getBody());
        assertEquals("/api/v1/orders/"+orderId+"/cancellations/"+cancellationId, response.getHeaders().getLocation().toString());
        verify(service).request(userId, orderId, cancellationId);
    }

    @Test
    void enabledAdmissionStillReturnsPersistedBusinessRejectionsAs409() {
        var receipt = new CancellationResponse(cancellationId, orderId, CancellationStatus.REJECTED, RejectionReason.ORDER_FILLED, OffsetDateTime.now());
        when(service.request(userId, orderId, cancellationId)).thenReturn(receipt);
        var exception = assertThrows(OrderCancellationException.class,
                () -> new OrderCancellationController(service, true).request(orderId, jwt, new CancelOrderRequest(cancellationId)));
        assertEquals(receipt, exception.getResult());
        assertEquals(HttpStatus.CONFLICT, new OrderCancellationExceptionHandler().cancellationFailure(exception).getStatusCode());
    }

    @Test
    void disabledAdmissionStillAllowsOwnedHistoricalReceiptsToBeRead() {
        var receipt = new CancellationResponse(cancellationId, orderId, CancellationStatus.REQUESTED, null, OffsetDateTime.now());
        when(service.find(userId, orderId, cancellationId)).thenReturn(receipt);
        assertEquals(receipt, new OrderCancellationController(service, false).find(orderId, cancellationId, jwt).getBody());
        verify(service).find(userId, orderId, cancellationId);
        verifyNoMoreInteractions(service);
    }
}
