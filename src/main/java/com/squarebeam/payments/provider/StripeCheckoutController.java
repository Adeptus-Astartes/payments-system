package com.squarebeam.payments.provider;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.*;

import java.security.Principal;
import java.util.Map;
import java.util.UUID;

import static com.squarebeam.payments.api.CheckoutRequest.authenticatedUser;

@RestController
@ConditionalOnProperty(name = "payments.stripe.enabled", havingValue = "true")
class StripeCheckoutController {
    private final JdbcClient jdbc;
    private final PaymentProvider provider;
    private final String account;

    StripeCheckoutController(JdbcClient jdbc, PaymentProvider provider, @Value("${payments.sandbox.account}") String account) {
        this.jdbc = jdbc;
        this.provider = provider;
        this.account = account;
    }

    private static final String ACTIVE = """
            SELECT p.id AS payment_id, p.order_id, p.amount_minor, p.currency, p.provider_payment_id AS external_id
            FROM payments p JOIN orders o ON o.id = p.order_id
            WHERE p.id = ? AND o.user_id = ? AND p.account = ? AND p.provider = 'stripe'
              AND p.environment = 'SANDBOX' AND p.state = 'PENDING' AND o.status = 'PENDING'
              AND o.expires_at > clock_timestamp()
            """;

    @GetMapping("/v1/payments/{id}/checkout")
    ResponseEntity<?> checkout(Principal principal, @PathVariable UUID id) {
        UUID buyer = authenticatedUser(principal);
        var purchase = jdbc.sql(ACTIVE).params(id, buyer, account).query(PaymentProvider.Purchase.class).optional();
        if (purchase.isEmpty()) return ResponseEntity.notFound().build();
        try {
            var intent = provider.retrieve(purchase.get());
            if (intent.status() != PaymentProvider.Status.READY || intent.clientSecret() == null
                    || !jdbc.sql(ACTIVE).params(id, buyer, account).query(PaymentProvider.Purchase.class).optional().equals(purchase)) {
                return ResponseEntity.status(409).build();
            }
            return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(Map.of("clientSecret", intent.clientSecret()));
        } catch (PaymentProvider.Retry | PaymentProvider.Mismatch e) {
            return ResponseEntity.status(503).build();
        }
    }
}
