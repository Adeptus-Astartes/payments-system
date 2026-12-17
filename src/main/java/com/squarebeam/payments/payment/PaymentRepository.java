package com.squarebeam.payments.payment;

import com.squarebeam.payments.order.Order;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public class PaymentRepository {
    private final JdbcClient jdbc;

    public PaymentRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<PaymentState> findState(UUID paymentId, UUID userId) {
        return jdbc.sql("""
                SELECT p.state FROM payments p JOIN orders o ON o.id = p.order_id
                WHERE p.id = ? AND o.user_id = ?
                """).params(paymentId, userId).query(String.class).optional().map(PaymentState::valueOf);
    }

    UUID lockExisting(UUID orderId) {
        return jdbc.sql("SELECT id FROM payments WHERE order_id = ? FOR UPDATE")
                .param(orderId).query(UUID.class).single();
    }

    UUID create(Order order, PaymentService.Provider provider) {
        UUID id = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO payments (id, order_id, amount_minor, currency, provider, account, environment)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """).params(id, order.id(), order.totalMinor(), order.currency(),
                provider.name(), provider.account(), provider.environment().name()).update();
        jdbc.sql("""
                INSERT INTO payment_transitions (payment_id, next_state, reason, correlation_id)
                VALUES (?, 'CREATING', 'CHECKOUT_ACCEPTED', ?)
                """).params(id, order.checkoutId()).update();
        jdbc.sql("""
                INSERT INTO provider_operations (payment_id, operation, provider_key, request_parameters)
                SELECT id, 'CREATE', 'create:' || id, jsonb_build_object(
                    'paymentId', id, 'orderId', order_id, 'amountMinor', amount_minor, 'currency', currency,
                    'provider', provider, 'account', account, 'environment', environment)
                FROM payments WHERE id = ?
                """).param(id).update();
        return id;
    }
}
