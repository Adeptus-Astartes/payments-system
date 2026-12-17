package com.squarebeam.payments.order;

import java.time.Instant;
import java.util.UUID;

public record Order(
        UUID id,
        UUID userId,
        UUID checkoutId,
        String lineItems,
        long totalMinor,
        String currency,
        Instant createdAt,
        Instant expiresAt,
        OrderStatus status
) {
    public boolean isPayableAt(Instant now) {
        return status == OrderStatus.PAYABLE && now.isBefore(expiresAt);
    }
}
