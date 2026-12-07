package com.tj.orderrisk.controller;

import com.tj.orderrisk.dto.RiskCheckRequest;
import com.tj.orderrisk.dto.RiskCheckResponse;
import com.tj.orderrisk.service.OrderRiskService;
import org.junit.jupiter.api.Test;
import org.springframework.security.access.AccessDeniedException;
import org.springframework.security.oauth2.jwt.Jwt;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class OrderRiskControllerTest {

    @Test
    void derivesAnOmittedOwnerFromTheAuthenticatedSubject() {
        UUID userId = UUID.randomUUID();
        var service = mock(OrderRiskService.class);
        var controller = new OrderRiskController(service);
        var request = new RiskCheckRequest();
        when(service.validateOrderRisk(request)).thenReturn(RiskCheckResponse.builder().approved(true).build());

        assertEquals(200, controller.placeOrder(request, identity(userId)).getStatusCode().value());
        assertEquals(userId, request.getUserId());
        verify(service).validateOrderRisk(request);
    }

    @Test
    void rejectsAnotherOwnerBeforeRiskOrLedgerCalls() {
        var service = mock(OrderRiskService.class);
        var controller = new OrderRiskController(service);
        var request = RiskCheckRequest.builder().userId(UUID.randomUUID()).build();

        assertThrows(AccessDeniedException.class, () -> controller.placeOrder(request, identity(UUID.randomUUID())));
        verifyNoInteractions(service);
    }

    private Jwt identity(UUID userId) {
        return Jwt.withTokenValue("verified-test-token").header("alg", "HS256").subject(userId.toString()).build();
    }
}
