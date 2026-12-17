package com.squarebeam.payments.payment;

import com.squarebeam.payments.order.Order;
import com.squarebeam.payments.order.OrderRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;

@Service
public class PaymentService {
    public record Accepted(UUID paymentId, String statusUrl) {}
    public record Status(UUID paymentId, PaymentState status) {}
    public record Provider(String name, String account, Payment.Environment environment) {}

    public interface Checkout {
        Provider validateAndReserve(Order order);
    }

    public static class Conflict extends RuntimeException {
        public Conflict(String code) {
            super(code);
        }
    }

    private final OrderRepository orders;
    private final PaymentRepository payments;
    private final Optional<Checkout> checkout;

    public PaymentService(OrderRepository orders, PaymentRepository payments, Optional<Checkout> checkout) {
        this.orders = orders;
        this.payments = payments;
        this.checkout = checkout;
    }

    public Status status(UUID userId, UUID paymentId) {
        return new Status(paymentId, payments.findState(paymentId, userId).orElseThrow(NotFound::new));
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Accepted submit(UUID userId, UUID orderId, UUID key) {
        if (!orders.isOwnedBy(orderId, userId)) {
            throw new NotFound();
        }
        var claim = new PaymentRepository.Claim(userId, digest(key.toString()), digest("POST /v1/payments " + orderId));
        var replay = payments.claimOrReplay(claim);
        if (replay.isPresent()) {
            return replay.get();
        }

        Order order = orders.lockOwned(orderId, userId).orElseThrow(NotFound::new);
        UUID id = switch (order.status()) {
            case PENDING -> payments.lockExisting(order.id());
            case PAYABLE -> create(order);
            case EXPIRED -> throw new Conflict("STALE_QUOTE");
            default -> throw new Conflict("ORDER_CLOSED");
        };
        var accepted = new Accepted(id, "/v1/payments/" + id);
        payments.complete(claim, accepted);
        return accepted;
    }

    private UUID create(Order order) {
        if (!order.isPayableAt(Instant.now())) {
            throw new Conflict("STALE_QUOTE");
        }
        Provider provider = checkout.orElseThrow(CheckoutUnavailable::new).validateAndReserve(order);
        if (!orders.markPending(order)) {
            throw new Conflict("STALE_QUOTE");
        }
        return payments.create(order, provider);
    }

    private static byte[] digest(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    static class NotFound extends RuntimeException {}
    static class CheckoutUnavailable extends RuntimeException {}
}
