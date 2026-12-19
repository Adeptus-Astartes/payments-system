package com.squarebeam.payments.delivery;

import com.squarebeam.payments.order.OrderStatus;
import com.squarebeam.payments.payment.PaymentState;
import com.squarebeam.payments.provider.PaymentProvider;
import com.squarebeam.payments.provider.PaymentProvider.Purchase;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.UUID;

class FulfillmentConsumer {
    private static final Logger log = LoggerFactory.getLogger(FulfillmentConsumer.class);
    enum Status { FULFILLED, BLOCKED, REVIEW }

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final PaymentProvider provider;
    private final String account;

    FulfillmentConsumer(JdbcClient jdbc, TransactionTemplate tx, PaymentProvider provider, String account) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.provider = provider;
        this.account = account;
    }

    // Publication can race the publisher's acknowledgment. The committed outbox row is authoritative.
    private Purchase eligible(Capture event, boolean lock) {
        String sql = """
                SELECT p.provider_payment_id FROM orders o
                JOIN payments p ON p.order_id = o.id
                JOIN outbox e ON e.aggregate_id = o.id
                WHERE o.id = :orderId AND o.status = :paidOrder AND p.id = :paymentId AND p.state = :paidPayment
                  AND p.account = :account AND p.environment = 'SANDBOX' AND p.provider = 'stripe'
                  AND p.amount_minor = :amount AND p.currency = :currency
                  AND e.event_id = :eventId AND e.type = :type AND e.version = :version
                  AND e.schema_version = :schema AND e.payload = jsonb_build_object(
                    'orderId', o.id, 'paymentId', p.id, 'amountMinor', p.amount_minor, 'currency', p.currency)
                """ + (lock ? " FOR UPDATE OF o, p" : "");
        return jdbc.sql(sql).param("orderId", event.orderId()).param("paidOrder", OrderStatus.PAID.name())
                .param("paymentId", event.paymentId()).param("paidPayment", PaymentState.PAID.name())
                .param("account", account).param("amount", event.amountMinor()).param("currency", event.currency())
                .param("eventId", event.eventId()).param("type", event.type()).param("version", event.version())
                .param("schema", event.schemaVersion()).query(String.class).optional()
                .map(event::purchase).orElseThrow(Capture.Invalid::new);
    }

    boolean captured(Purchase purchase) {
        try {
            var intent = provider.retrieve(purchase);
            return purchase.externalId().equals(intent.id()) && intent.status() == PaymentProvider.Status.CAPTURED;
        } catch (PaymentProvider.Mismatch mismatch) {
            return false;
        }
    }

    @KafkaListener(topics = Capture.TOPIC, groupId = Capture.GROUP)
    public void receive(ConsumerRecord<String, String> record) {
        var event = Capture.decode(record.key(), record.value());
        if (jdbc.sql("SELECT EXISTS (SELECT 1 FROM consumer_inbox WHERE consumer_name = ? AND event_id = ?)")
                .params(Capture.GROUP, event.eventId()).query(Boolean.class).single()) return;

        Purchase purchase = eligible(event, false);
        boolean grant = captured(purchase);
        tx.executeWithoutResult(ignored -> {
            int inserted = jdbc.sql("""
                    INSERT INTO consumer_inbox(consumer_name, event_id) VALUES (?, ?) ON CONFLICT DO NOTHING
                    """).params(Capture.GROUP, event.eventId()).update();
            if (inserted == 0) return;
            if (!purchase.equals(eligible(event, true))) throw new Capture.Invalid();
            int created = jdbc.sql("""
                    INSERT INTO fulfillments(order_id, payment_id, status)
                    VALUES (?, ?, ?) ON CONFLICT (order_id) DO NOTHING
                    """).params(event.orderId(), event.paymentId(), (grant ? Status.FULFILLED : Status.BLOCKED).name()).update();
            if (created == 0) return;
            if (!grant) {
                log.error("Blocked fulfillment for order {} after Stripe verification", event.orderId());
                return;
            }
            jdbc.sql("""
                    INSERT INTO entitlements(order_id, line_number)
                    SELECT id, generate_series(1, jsonb_array_length(line_items)) FROM orders WHERE id = ?
                    """).param(event.orderId()).update();
        });
    }

    void deadLetter(ConsumerRecord<?, ?> record, Exception failure) {
        UUID id = null;
        if (record.key() instanceof String key && record.value() instanceof String body) {
            try {
                id = Capture.decode(key, body).eventId();
            } catch (Capture.Invalid ignored) {
                // Invalid records have no trusted identifier.
            }
        }
        jdbc.sql("""
                INSERT INTO delivery_failures(topic, partition_id, record_offset, event_id, reason)
                VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING
                """).params(record.topic(), record.partition(), record.offset(), id,
                org.springframework.core.NestedExceptionUtils.getMostSpecificCause(failure).getClass().getSimpleName()).update();
        log.error("Dead letter on {} partition {} offset {} event {}", record.topic(), record.partition(), record.offset(), id);
    }
}
