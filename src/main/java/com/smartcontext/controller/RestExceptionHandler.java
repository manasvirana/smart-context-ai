package com.smartcontext.controller;

import com.smartcontext.service.DocumentService.NotFoundException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.TypeMismatchException;
import org.springframework.core.io.buffer.DataBufferLimitException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.server.ServerWebInputException;

import java.util.Locale;
import java.util.Map;
import java.util.UUID;

@RestControllerAdvice
public class RestExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(RestExceptionHandler.class);
    private static final String INVALID_UUID = "document id must be a UUID (36 characters, no braces)";

    @ExceptionHandler(NotFoundException.class)
    public ResponseEntity<Map<String, String>> notFound(NotFoundException e) {
        return error(HttpStatus.NOT_FOUND, e.getMessage() == null ? "not found" : e.getMessage());
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> badRequest(IllegalArgumentException e) {
        return error(HttpStatus.BAD_REQUEST, e.getMessage() == null ? "bad request" : e.getMessage());
    }

    @ExceptionHandler({ServerWebInputException.class, TypeMismatchException.class})
    public ResponseEntity<Map<String, String>> invalidInput(Exception e) {
        if (isInvalidUuid(e)) {
            return error(HttpStatus.BAD_REQUEST, INVALID_UUID);
        }
        String reason = e instanceof ServerWebInputException input ? input.getReason() : null;
        return error(HttpStatus.BAD_REQUEST, reason == null ? "invalid request" : reason);
    }

    @ExceptionHandler(DataBufferLimitException.class)
    public ResponseEntity<Map<String, String>> tooLarge(DataBufferLimitException e) {
        return error(HttpStatus.PAYLOAD_TOO_LARGE, "upload is too large");
    }

    @ExceptionHandler(ResponseStatusException.class)
    public ResponseEntity<Map<String, String>> statusError(ResponseStatusException e) {
        HttpStatus status = HttpStatus.resolve(e.getStatusCode().value());
        String message = status == null ? "request failed" : status.getReasonPhrase().toLowerCase(Locale.ROOT);
        return ResponseEntity.status(e.getStatusCode())
                .headers(e.getHeaders())
                .body(Map.of("error", message));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, String>> serverError(Exception e) {
        log.error("request failed", e);
        return error(HttpStatus.INTERNAL_SERVER_ERROR, "internal server error");
    }

    private ResponseEntity<Map<String, String>> error(HttpStatus status, String message) {
        return ResponseEntity.status(status).body(Map.of("error", message));
    }

    private boolean isInvalidUuid(Throwable e) {
        Throwable root = e;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        if (root instanceof TypeMismatchException t && UUID.class.equals(t.getRequiredType())) {
            return true;
        }
        String message = root.getMessage();
        return message != null && message.toLowerCase(Locale.ROOT).contains("uuid");
    }
}
