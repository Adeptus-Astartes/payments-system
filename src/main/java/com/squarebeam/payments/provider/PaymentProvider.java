package com.squarebeam.payments.provider;

import java.util.UUID;

public interface PaymentProvider {
    record Purchase(UUID paymentId, UUID orderId, long amountMinor, String currency, String externalId) {}

    enum Status { READY, PROCESSING, CAPTURED, CANCELED, REVIEW }

    record Intent(String id, Status status, String clientSecret) {
        @Override public String toString() { return "Intent[" + status + "]"; }
    }

    class Retry extends RuntimeException {}
    class Mismatch extends RuntimeException {}

    Intent create(Purchase purchase, String key);
    Intent retrieve(Purchase purchase);
    Intent cancel(Purchase purchase, String key);
}
