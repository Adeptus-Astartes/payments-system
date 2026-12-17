package com.squarebeam.payments.payment;

import com.squarebeam.payments.idempotency.ApiRequest;
import com.squarebeam.payments.idempotency.ApiRequestRepository;
import com.squarebeam.payments.order.Order;
import com.squarebeam.payments.order.OrderRepository;
import com.squarebeam.payments.provider.ProviderOperationRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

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
    private final ApiRequestRepository requests;
    private final ProviderOperationRepository operations;
    private final Optional<Checkout> checkout;

    public PaymentService(OrderRepository orders, PaymentRepository payments,
                          ApiRequestRepository requests, ProviderOperationRepository operations,
                          Optional<Checkout> checkout) {
        this.orders = orders;
        this.payments = payments;
        this.requests = requests;
        this.operations = operations;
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
        var claim = ApiRequest.payment(userId, key, orderId);
        try {
            var replay = requests.claimOrReplay(claim);
            if (replay.isPresent()) {
                var response = replay.get();
                return new Accepted(response.paymentId(), response.statusUrl());
            }
        } catch (ApiRequestRepository.KeyReused e) {
            throw new Conflict("IDEMPOTENCY_KEY_REUSED");
        }

        Order order = orders.lockOwned(orderId, userId).orElseThrow(NotFound::new);
        UUID id = switch (order.status()) {
            case PENDING -> payments.lockExisting(order.id());
            case PAYABLE -> create(order);
            case EXPIRED -> throw new Conflict("STALE_QUOTE");
            default -> throw new Conflict("ORDER_CLOSED");
        };
        var accepted = new Accepted(id, "/v1/payments/" + id);
        requests.complete(claim, accepted.paymentId(), accepted.statusUrl());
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
        UUID paymentId = payments.create(order, provider);
        operations.enqueueCreate(paymentId);
        return paymentId;
    }

    static class NotFound extends RuntimeException {}
    static class CheckoutUnavailable extends RuntimeException {}
}
