package com.squarebeam.payments.delivery;

import com.squarebeam.payments.delivery.FulfillmentConsumer.Status;
import com.squarebeam.payments.provider.PaymentProvider;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.OffsetDateTime;
import java.util.UUID;

class DeliveryMonitor {
    private static final Logger log = LoggerFactory.getLogger(DeliveryMonitor.class);
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final PaymentProvider provider;
    private final String account;
    private final KafkaListenerEndpointRegistry registry;
    private enum DueState { READY, RETRY }

    DeliveryMonitor(JdbcClient jdbc, TransactionTemplate tx, PaymentProvider provider, String account,
                    KafkaListenerEndpointRegistry registry) {
        this.registry = registry;
        this.jdbc = jdbc;
        this.tx = tx;
        this.provider = provider;
        this.account = account;
    }

    record Check(UUID paymentId, UUID orderId, long amountMinor, String currency, String externalId,
                 OffsetDateTime checkAfter) {}

    @Scheduled(fixedDelay = 1000)
    public void reconcile() {
        var due = jdbc.sql("""
                WITH candidate AS (
                    SELECT f.order_id, p.amount_minor, p.currency, p.provider_payment_id
                    FROM fulfillments f JOIN payments p ON p.id = f.payment_id
                    WHERE f.status = ? AND f.check_after <= now() AND p.account = ?
                      AND p.provider = 'stripe' AND p.environment = 'SANDBOX'
                    ORDER BY f.check_after LIMIT 1 FOR UPDATE OF f SKIP LOCKED
                )
                UPDATE fulfillments f SET check_after = now() + interval '5 minutes'
                FROM candidate c WHERE c.order_id = f.order_id
                RETURNING f.payment_id, f.order_id, c.amount_minor, c.currency,
                    c.provider_payment_id AS external_id, f.check_after
                """).params(Status.FULFILLED.name(), account).query(Check.class).optional();
        if (due.isEmpty()) return;
        var job = due.get();
        var purchase = new PaymentProvider.Purchase(job.paymentId(), job.orderId(), job.amountMinor(),
                job.currency(), job.externalId());
        var intent = provider.retrieve(purchase);
        if (!job.externalId().equals(intent.id())) throw new PaymentProvider.Mismatch();
        boolean valid = intent.status() == PaymentProvider.Status.CAPTURED;
        tx.executeWithoutResult(ignored -> {
            int won = jdbc.sql("""
                    UPDATE fulfillments SET status = ?, check_after = now() + interval '1 day'
                    WHERE order_id = ? AND status = ? AND check_after = ?
                    """).params((valid ? Status.FULFILLED : Status.REVIEW).name(), job.orderId(),
                    Status.FULFILLED.name(), job.checkAfter()).update();
            if (!valid && won == 1) {
                jdbc.sql("UPDATE entitlements SET revoked_at = now() WHERE order_id = ? AND revoked_at IS NULL")
                        .param(job.orderId()).update();
                log.error("Suspended entitlements for order {} after Stripe reconciliation", job.orderId());
            }
        });
    }

    @Scheduled(fixedDelay = 60000)
    public void checkBacklog() {
        for (var container : registry.getListenerContainers()) {
            container.metrics().forEach((client, metrics) -> metrics.forEach((name, metric) -> {
                if ("records-lag-max".equals(name.name()) && metric.metricValue() instanceof Number lag
                        && lag.doubleValue() > 100) log.warn("Kafka consumer {} lag {} records", client, lag);
            }));
        }
        // Measure end-to-end delay, including records that have left Kafka but have no committed inbox row.
        var late = jdbc.sql("""
                SELECT count(*) FROM outbox e JOIN payments p ON p.order_id = e.aggregate_id
                LEFT JOIN consumer_inbox i ON i.event_id = e.event_id AND i.consumer_name = ?
                WHERE e.type = ? AND p.account = ? AND e.created_at < now() - interval '5 minutes'
                  AND (e.published_at IS NULL OR i.event_id IS NULL)
                """).params(Capture.GROUP, Capture.TYPE, account).query(Long.class).single();
        if (late > 0) log.error("{} capture events overdue for publication or fulfillment", late);
        var stuck = jdbc.sql("""
                SELECT count(*) FROM provider_operations op JOIN payments p ON p.id = op.payment_id
                WHERE p.account = :account AND (op.lease_until < now() - interval '5 minutes'
                    OR (op.state IN (:ready, :retry) AND op.next_retry_at < now() - interval '5 minutes'))
                """).param("account", account).param("ready", DueState.READY.name())
                .param("retry", DueState.RETRY.name()).query(Long.class).single();
        if (stuck > 0) log.error("{} provider operations overdue for processing", stuck);
    }
}
