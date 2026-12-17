package com.squarebeam.payments.payment;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.security.Principal;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/v1/payments")
public class PaymentController {
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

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
        return ResponseEntity.accepted().body(service.submit(userId, orderId(body), key));
    }

    @GetMapping("/{id}")
    public PaymentService.Status status(Principal principal, @PathVariable String id) {
        return service.status(authenticatedUser(principal), uuid(id, HttpStatus.BAD_REQUEST));
    }

    private static UUID authenticatedUser(Principal principal) {
        if (principal == null) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
        }
        return uuid(principal.getName(), HttpStatus.UNAUTHORIZED);
    }

    private static UUID orderId(byte[] body) {
        try {
            var json = JSON.readTree(body);
            if (json != null && json.isObject() && json.size() == 1 && json.path("orderId").isString()) {
                return uuid(json.get("orderId").stringValue(), HttpStatus.BAD_REQUEST);
            }
        } catch (JacksonException ignored) {
            // Keep parser details and request contents out of the response.
        }
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    }

    private static UUID uuid(String value, HttpStatus error) {
        try {
            UUID id = UUID.fromString(value);
            if (id.toString().equalsIgnoreCase(value)) {
                return id;
            }
        } catch (IllegalArgumentException ignored) {
            // Reject noncanonical UUIDs as well as parse failures.
        }
        throw new ResponseStatusException(error);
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
