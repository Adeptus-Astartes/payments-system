package com.squarebeam.payments.payment;

import com.squarebeam.payments.order.Order;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class SandboxCheckout implements PaymentService.Checkout {
    private final JdbcClient jdbc;
    private final PaymentService.Provider provider;

    public SandboxCheckout(JdbcClient jdbc, @Value("${payments.sandbox.account}") String account) {
        if (account.isBlank()) throw new IllegalArgumentException("Missing sandbox account");
        this.jdbc = jdbc;
        this.provider = new PaymentService.Provider("stripe", account, Payment.Environment.SANDBOX);
    }

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public PaymentService.Provider validateAndReserve(Order order) {
        // The caller already holds the order lock. Validate the single quoted line before reserving it.
        String product = jdbc.sql("""
                SELECT p.id FROM orders o
                JOIN checkout_quotes q ON q.id = o.checkout_id AND q.user_id = o.user_id
                JOIN products p ON p.id = q.product_id
                WHERE o.id = ? AND o.expires_at = q.expires_at AND q.expires_at > clock_timestamp()
                  AND (o.total_minor, o.currency) = (q.total_minor, q.currency)
                  AND (p.unit_minor, p.currency, p.description) = (q.total_minor, q.currency, q.description)
                  AND o.line_items = jsonb_build_array(jsonb_build_object(
                      'productId', q.product_id, 'description', q.description, 'quantity', 1, 'unitMinor', q.total_minor))
                FOR UPDATE OF p
                """).param(order.id()).query(String.class).optional()
                .orElseThrow(() -> new PaymentService.Conflict("STALE_QUOTE"));

        int reserved = jdbc.sql("""
                UPDATE products SET available_units = available_units - 1
                WHERE id = ? AND (available_units IS NULL OR available_units > 0)
                """).param(product).update();
        if (reserved != 1) throw new PaymentService.Conflict("INVENTORY_UNAVAILABLE");

        jdbc.sql("INSERT INTO product_reservations (order_id, product_id) VALUES (?, ?)")
                .params(order.id(), product).update();
        return provider;
    }
}
