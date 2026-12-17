package com.squarebeam.payments.payment;

import org.junit.jupiter.api.Test;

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
}