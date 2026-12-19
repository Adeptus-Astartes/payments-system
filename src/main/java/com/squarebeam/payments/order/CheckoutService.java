package com.squarebeam.payments.order;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Service
public class CheckoutService {
    public record Quote(UUID checkoutId, String description, long totalMinor, String currency,
                        Instant expiresAt, boolean expired, UUID orderId) {}
    public record Created(UUID orderId) {}
    public record Summary(UUID orderId, String description, long totalMinor, String currency,
                          Instant expiresAt, OrderStatus status, UUID paymentId) {}

    static class NotFound extends RuntimeException {}
    static class StaleQuote extends RuntimeException {}

    private final JdbcClient jdbc;

    public CheckoutService(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public Quote start(UUID buyer, String productId) {
        UUID id = jdbc.sql("""
                INSERT INTO checkout_quotes (user_id, product_id, description, total_minor, currency, expires_at)
                SELECT ?, id, description, unit_minor, currency, now() + interval '30 minutes'
                FROM products WHERE id = ?
                RETURNING id
                """).params(buyer, productId).query(UUID.class).optional().orElseThrow(NotFound::new);
        return quote(buyer, id);
    }

    public Quote quote(UUID buyer, UUID checkoutId) {
        return jdbc.sql("""
                SELECT q.id AS checkout_id, q.description, q.total_minor, q.currency, q.expires_at,
                       q.expires_at <= now() AS expired, o.id AS order_id
                FROM checkout_quotes q
                LEFT JOIN orders o ON o.checkout_id = q.id AND o.user_id = q.user_id
                WHERE q.id = ? AND q.user_id = ?
                """).params(checkoutId, buyer).query(Quote.class).optional().orElseThrow(NotFound::new);
    }

    @Transactional
    public Created create(UUID buyer, UUID checkoutId) {
        // The only input is the immutable quote. Concurrent attempts share orders.checkout_id.
        var inserted = jdbc.sql("""
                INSERT INTO orders (id, user_id, checkout_id, line_items, total_minor, currency, expires_at)
                SELECT gen_random_uuid(), user_id, id,
                       jsonb_build_array(jsonb_build_object('productId', product_id, 'description', description,
                           'quantity', 1, 'unitMinor', total_minor)),
                       total_minor, currency, expires_at
                FROM checkout_quotes WHERE id = ? AND user_id = ? AND expires_at > clock_timestamp()
                ON CONFLICT (checkout_id) DO NOTHING RETURNING id
                """).params(checkoutId, buyer).query(UUID.class).optional();
        if (inserted.isPresent()) return new Created(inserted.get());

        // Read in a new statement so a concurrent winner is visible, even after expiry.
        Quote quote = quote(buyer, checkoutId);
        if (quote.orderId() != null) return new Created(quote.orderId());
        throw new StaleQuote();
    }

    public Summary summary(UUID buyer, UUID orderId) {
        return jdbc.sql("""
                SELECT o.id AS order_id, coalesce(line_items->0->>'description', 'Order') AS description,
                       o.total_minor, o.currency, o.expires_at, p.id AS payment_id,
                       CASE WHEN status = 'PAYABLE' AND expires_at <= now() THEN 'EXPIRED' ELSE status END AS status
                FROM orders o LEFT JOIN payments p ON p.order_id = o.id
                WHERE o.id = ? AND o.user_id = ?
                """).params(orderId, buyer).query(Summary.class).optional().orElseThrow(NotFound::new);
    }
}
