package com.squarebeam.payments.payment;

import java.time.Instant;
import java.util.UUID;

public record Payment(
        UUID id,
        UUID orderId,
        long amountMinor,
        String currency,
        String provider,
        String account,
        Environment environment,
        String providerPaymentId,
        PaymentState state,
        Instant createdAt
) {
    public enum Environment { SANDBOX, PROD }

    public Payment {
        if ((state == PaymentState.PENDING || state == PaymentState.PAID)
                && (providerPaymentId == null || providerPaymentId.isBlank())) {
            throw new IllegalArgumentException("Payment requires a provider binding");
        }
    }

    public Payment transitionTo(PaymentState next) {
        return transitionTo(next, providerPaymentId);
    }

    public Payment bindProviderPayment(String externalId) {
        if (providerPaymentId != null && !providerPaymentId.equals(externalId)) {
            throw new IllegalStateException("Cannot replace a provider binding");
        }
        return transitionTo(PaymentState.PENDING, externalId);
    }

    private Payment transitionTo(PaymentState next, String binding) {
        if (!PaymentStateMachine.canTransition(state, next)) {
            throw new IllegalStateException("Invalid payment transition from " + state + " to " + next);
        }
        return new Payment(id, orderId, amountMinor, currency, provider, account, environment,
                binding, next, createdAt);
    }
}
