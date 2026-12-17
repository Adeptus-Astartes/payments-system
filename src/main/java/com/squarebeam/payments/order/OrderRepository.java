package com.squarebeam.payments.order;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public class OrderRepository {
    private final JdbcClient jdbc;

    public OrderRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    public boolean isOwnedBy(UUID orderId, UUID userId) {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM orders WHERE id = ? AND user_id = ?)")
                .params(orderId, userId).query(Boolean.class).single();
    }

    public Optional<Order> lockOwned(UUID orderId, UUID userId) {
        return jdbc.sql("""
                SELECT id, user_id, checkout_id, line_items, total_minor, currency, created_at, expires_at, status
                FROM orders WHERE id = ? AND user_id = ? FOR UPDATE
                """).params(orderId, userId)
                .query((rs, row) -> new Order(
                        rs.getObject("id", UUID.class), rs.getObject("user_id", UUID.class),
                        rs.getObject("checkout_id", UUID.class), rs.getString("line_items"),
                        rs.getLong("total_minor"), rs.getString("currency"),
                        rs.getTimestamp("created_at").toInstant(), rs.getTimestamp("expires_at").toInstant(),
                        OrderStatus.valueOf(rs.getString("status"))))
                .optional();
    }

    public boolean markPending(Order order) {
        return jdbc.sql("""
                UPDATE orders SET status = 'PENDING'
                WHERE id = ? AND user_id = ? AND status = 'PAYABLE' AND expires_at > clock_timestamp()
                """).params(order.id(), order.userId()).update() == 1;
    }
}
