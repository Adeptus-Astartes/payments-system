package com.squarebeam.payments.order;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.security.Principal;
import java.util.Map;

import static com.squarebeam.payments.api.CheckoutRequest.*;

@RestController
@RequestMapping("/v1")
public class OrderController {
    private final CheckoutService checkout;

    public OrderController(CheckoutService checkout) {
        this.checkout = checkout;
    }

    @PostMapping(value = "/checkouts", consumes = "application/json")
    @ResponseStatus(HttpStatus.CREATED)
    public CheckoutService.Quote start(Principal principal, @RequestBody byte[] body) {
        return checkout.start(authenticatedUser(principal), singleField(body, "productId"));
    }

    @GetMapping("/checkouts/{id}")
    public CheckoutService.Quote quote(Principal principal, @PathVariable String id) {
        return checkout.quote(authenticatedUser(principal), uuid(id, HttpStatus.BAD_REQUEST));
    }

    @PostMapping(value = "/orders", consumes = "application/json")
    public CheckoutService.Created create(Principal principal, @RequestBody byte[] body) {
        return checkout.create(authenticatedUser(principal), uuid(singleField(body, "checkoutId"), HttpStatus.BAD_REQUEST));
    }

    @GetMapping("/orders/{id}")
    public CheckoutService.Summary summary(Principal principal, @PathVariable String id) {
        return checkout.summary(authenticatedUser(principal), uuid(id, HttpStatus.BAD_REQUEST));
    }

    @ExceptionHandler(CheckoutService.NotFound.class)
    @ResponseStatus(HttpStatus.NOT_FOUND)
    void notFound() {}

    @ExceptionHandler(CheckoutService.StaleQuote.class)
    @ResponseStatus(HttpStatus.CONFLICT)
    Map<String, String> stale() {
        return Map.of("code", "STALE_QUOTE");
    }
}
