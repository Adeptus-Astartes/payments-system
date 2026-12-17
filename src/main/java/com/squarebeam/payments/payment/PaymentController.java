package com.squarebeam.payments.payment;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.security.Principal;
import java.util.Map;
import java.util.UUID;

import static com.squarebeam.payments.api.CheckoutRequest.*;

@RestController
@RequestMapping("/v1/payments")
public class PaymentController {
    private final PaymentService service;

    public PaymentController(PaymentService service) {
        this.service = service;
    }

    @PostMapping(consumes = "application/json")
    public ResponseEntity<PaymentService.Accepted> submit(
            Principal principal, @RequestHeader HttpHeaders headers, @RequestBody byte[] body) {
        UUID userId = authenticatedUser(principal);
        var keys = headers.get("Idempotency-Key");
        if (keys == null || keys.size() != 1) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        UUID key = uuid(keys.getFirst(), HttpStatus.BAD_REQUEST);
        if (key.version() != 4 || key.variant() != 2) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        }
        UUID orderId = uuid(singleField(body, "orderId"), HttpStatus.BAD_REQUEST);
        return ResponseEntity.accepted().body(service.submit(userId, orderId, key));
    }

    @GetMapping("/{id}")
    public PaymentService.Status status(Principal principal, @PathVariable String id) {
        return service.status(authenticatedUser(principal), uuid(id, HttpStatus.BAD_REQUEST));
    }

    @ExceptionHandler(PaymentService.Conflict.class)
    @ResponseStatus(HttpStatus.CONFLICT)
    Map<String, String> conflict(PaymentService.Conflict conflict) {
        return Map.of("code", conflict.getMessage());
    }

    @ExceptionHandler(PaymentService.NotFound.class)
    @ResponseStatus(HttpStatus.NOT_FOUND)
    void notFound() {}

    @ExceptionHandler(PaymentService.CheckoutUnavailable.class)
    @ResponseStatus(HttpStatus.SERVICE_UNAVAILABLE)
    void unavailable() {}
}
