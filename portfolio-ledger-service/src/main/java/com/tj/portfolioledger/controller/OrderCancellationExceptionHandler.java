package com.tj.portfolioledger.controller;

import com.tj.portfolioledger.exception.OrderCancellationException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.mvc.method.annotation.ResponseEntityExceptionHandler;

@Slf4j
@RestControllerAdvice(assignableTypes = OrderCancellationController.class)
public class OrderCancellationExceptionHandler extends ResponseEntityExceptionHandler {
    @ExceptionHandler(OrderCancellationException.class)
    ResponseEntity<ProblemDetail> cancellationFailure(OrderCancellationException exception) {
        HttpStatus status = switch (exception.getReason()) {
            case NOT_FOUND -> HttpStatus.NOT_FOUND;
            case NOT_ENABLED -> HttpStatus.SERVICE_UNAVAILABLE;
            default -> HttpStatus.CONFLICT;
        };
        String detail = switch (exception.getReason()) {
            case NOT_FOUND -> "Owned order or cancellation request was not found";
            case NOT_ENABLED -> "Cancellation processing is not enabled";
            case IDEMPOTENCY_CONFLICT -> "Cancellation identity was already used for another order";
            case REQUEST_REJECTED -> "Cancellation request was rejected: " + exception.getResult().reason();
        };
        var body = ProblemDetail.forStatusAndDetail(status, detail);
        body.setTitle(status.getReasonPhrase());

        if (exception.getResult() != null) {
            body.setProperty("cancellation", exception.getResult());
        }

        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_PROBLEM_JSON).body(body);
    }

    @ExceptionHandler(IllegalArgumentException.class)
    ResponseEntity<ProblemDetail> invalidRequest(IllegalArgumentException exception) {
        return problem(HttpStatus.BAD_REQUEST, "Invalid cancellation request");
    }

    @ExceptionHandler({DataIntegrityViolationException.class, org.jooq.exception.IntegrityConstraintViolationException.class})
    ResponseEntity<ProblemDetail> conflict(RuntimeException exception) {
        log.warn("Cancellation request conflicted with database state", exception);
        return problem(HttpStatus.CONFLICT, "Cancellation request conflicts with database state");
    }

    @ExceptionHandler({DataAccessException.class, org.jooq.exception.DataAccessException.class})
    ResponseEntity<ProblemDetail> unavailable(RuntimeException exception) {
        log.error("Cancellation storage operation failed", exception);
        return problem(HttpStatus.SERVICE_UNAVAILABLE, "Cancellation storage is unavailable; retry later");
    }

    @ExceptionHandler(Exception.class)
    ResponseEntity<ProblemDetail> unexpected(Exception exception) {
        log.error("Cancellation request failed", exception);
        return problem(HttpStatus.INTERNAL_SERVER_ERROR, "Cancellation request failed");
    }

    private ResponseEntity<ProblemDetail> problem(HttpStatus status, String detail) {
        var body = ProblemDetail.forStatusAndDetail(status, detail);
        body.setTitle(status.getReasonPhrase());

        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_PROBLEM_JSON).body(body);
    }
}
