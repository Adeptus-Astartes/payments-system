package com.squarebeam.payments.payment;

import com.squarebeam.payments.order.Order;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Arrays;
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

    record Claim(UUID userId, byte[] keyDigest, byte[] requestHash) {}

    Optional<PaymentService.Accepted> claimOrReplay(Claim claim) {
        int inserted = jdbc.sql("""
                INSERT INTO api_requests (user_id, operation, key_digest, request_hash)
                VALUES (?, 'POST /v1/payments', ?, ?) ON CONFLICT DO NOTHING
                """).params(claim.userId(), claim.keyDigest(), claim.requestHash()).update();
        if (inserted == 1) {
            return Optional.empty();
        }

        // READ COMMITTED gives this statement a fresh snapshot after a concurrent insert commits.
        return Optional.of(jdbc.sql("""
                SELECT request_hash, http_status, response->>'paymentId' AS id, response->>'statusUrl' AS url
                FROM api_requests WHERE user_id = ? AND operation = 'POST /v1/payments' AND key_digest = ?
                """).params(claim.userId(), claim.keyDigest()).query((rs, row) -> {
            if (!Arrays.equals(claim.requestHash(), rs.getBytes("request_hash"))) {
                throw new PaymentService.Conflict("IDEMPOTENCY_KEY_REUSED");
            }
            if (rs.getInt("http_status") != 202) {
                throw new IllegalStateException("Incomplete payment claim");
            }
            return new PaymentService.Accepted(UUID.fromString(rs.getString("id")), rs.getString("url"));
        }).single());
    }

    void complete(Claim claim, PaymentService.Accepted result) {
        int updated = jdbc.sql("""
                UPDATE api_requests SET payment_id = ?, http_status = 202,
                    response = jsonb_build_object('paymentId', ?::uuid, 'statusUrl', ?::text)
                WHERE user_id = ? AND operation = 'POST /v1/payments' AND key_digest = ? AND payment_id IS NULL
                """).params(result.paymentId(), result.paymentId(), result.statusUrl(),
                claim.userId(), claim.keyDigest()).update();
        if (updated != 1) {
            throw new IllegalStateException("Missing payment claim");
        }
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
