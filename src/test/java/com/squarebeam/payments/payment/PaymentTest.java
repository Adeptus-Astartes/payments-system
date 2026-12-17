package com.squarebeam.payments.payment;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.UUID;

import static com.squarebeam.payments.payment.PaymentState.*;
import static org.junit.jupiter.api.Assertions.*;

class PaymentTest {
    @Test
    void terminalStatesCannotRegressOrRepeat() {
        for (PaymentState next : PaymentState.values()) {
            assertFalse(PaymentStateMachine.canTransition(PAID, next));
            assertFalse(PaymentStateMachine.canTransition(CANCELED, next));
        }
    }

    @Test
    void requiresBindingAndRejectsCaptureFromCreating() {
        var payment = new Payment(UUID.randomUUID(), UUID.randomUUID(), 100, "USD", "stripe",
                "merchant", Payment.Environment.SANDBOX, null, CREATING, Instant.now());
        assertThrows(IllegalArgumentException.class, () -> payment.transitionTo(PENDING));
        assertThrows(IllegalStateException.class, () -> payment.transitionTo(PAID));
        assertEquals(REVIEW, payment.transitionTo(REVIEW).state());
        var bound = payment.bindProviderPayment("pi_test");
        assertEquals(PENDING, bound.state());
        assertEquals(PAID, bound.transitionTo(PAID).state());
        assertThrows(IllegalStateException.class, () -> bound.transitionTo(REVIEW).bindProviderPayment("pi_other"));
        assertEquals(CREATING, payment.state());
    }

    @Test
    void rejectsUntrustedInputBeforeCallingService() {
        var controller = new PaymentController(null);
        var headers = new HttpHeaders();
        headers.add("Idempotency-Key", UUID.randomUUID().toString());
        String field = "\"orderId\":\"" + UUID.randomUUID() + "\"";
        String user = UUID.randomUUID().toString();
        assertEquals(401, assertThrows(ResponseStatusException.class,
                () -> controller.submit(null, headers, new byte[0])).getStatusCode().value());
        for (String body : new String[]{"{}", "{" + field + ",\"amount\":1}", "{" + field + "," + field + "}",
                "{" + field + "}{}", "{\"orderId\":\"1-1-1-1-1\"}"}) {
            assertEquals(400, assertThrows(ResponseStatusException.class,
                    () -> controller.submit(() -> user, headers, body.getBytes())).getStatusCode().value());
        }
    }
}
