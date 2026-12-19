package com.squarebeam.payments.provider;

import com.squarebeam.payments.provider.PaymentProvider.Purchase;
import com.squarebeam.payments.provider.PaymentProvider.Status;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.UUID;

class ProviderWorker {
    record Job(UUID paymentId, UUID orderId, long amountMinor, String currency, String externalId,
               String operation, String providerKey, UUID leaseToken, int attempts,
               boolean expired, boolean pastDeadline) {
        Purchase purchase() { return new Purchase(paymentId, orderId, amountMinor, currency, externalId); }
        boolean creating() { return operation.equals("CREATE"); }
    }

    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final PaymentProvider provider;
    private final String account;
    private final WebhookInbox inbox;

    ProviderWorker(JdbcClient jdbc, TransactionTemplate tx, PaymentProvider provider, String account) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.provider = provider;
        this.account = account;
        this.inbox = new WebhookInbox(jdbc, account);
    }

    Job claim() {
        Job job = jdbc.sql("""
                WITH due AS (
                  SELECT op.payment_id, op.operation, p.order_id, p.amount_minor, p.currency,
                         p.provider_payment_id, o.expires_at
                  FROM provider_operations op JOIN payments p ON p.id = op.payment_id
                  JOIN orders o ON o.id = p.order_id
                  WHERE p.provider = 'stripe' AND p.environment = 'SANDBOX' AND p.account = ?
                    AND o.status = 'PENDING'
                    AND ((op.operation = 'CREATE' AND p.state = 'CREATING' AND p.provider_payment_id IS NULL)
                      OR (op.operation = 'SYNC' AND p.state = 'PENDING'))
                    AND ((op.state IN ('READY','RETRY') AND (op.next_retry_at <= now()
                        OR EXISTS (SELECT 1 FROM webhook_inbox w WHERE w.provider = p.provider
                            AND w.account = p.account AND w.environment = p.environment
                            AND w.object_id = p.provider_payment_id AND w.state = 'READY')))
                      OR (op.state = 'IN_PROGRESS' AND op.lease_until <= now()))
                  ORDER BY op.next_retry_at LIMIT 1 FOR UPDATE OF op SKIP LOCKED
                )
                UPDATE provider_operations op SET state = 'IN_PROGRESS', lease_token = gen_random_uuid(),
                    lease_until = now() + interval '60 seconds', attempts = attempts + 1,
                    first_attempt_at = coalesce(first_attempt_at, now())
                FROM due d WHERE op.payment_id = d.payment_id AND op.operation = d.operation
                RETURNING op.payment_id, d.order_id, d.amount_minor, d.currency, d.provider_payment_id AS external_id,
                    op.operation, op.provider_key, op.lease_token, op.attempts, d.expires_at <= now() AS expired,
                    op.first_attempt_at <= now() - interval '23 hours' AS past_deadline
                """).param(account).query(Job.class).optional().orElse(null);
        if (job != null && !job.creating()) inbox.claim(job.externalId(), job.leaseToken());
        return job;
    }

    @Scheduled(fixedDelay = 1000)
    public void reconcileInbox() {
        inbox.reconcileUnboundAndTerminal();
    }

    @Scheduled(fixedDelay = 500)
    public void run() {
        Job job = tx.execute(ignored -> claim());
        if (job == null) return;
        try {
            if (job.pastDeadline()) {
                finish(job, "REVIEW", null);
            } else if (job.creating()) {
                if (job.expired() && job.attempts() == 1) {
                    finish(job, "CANCELED", null);
                    return;
                }
                var intent = provider.create(job.purchase(), job.providerKey());
                try {
                    finish(job, "PENDING", intent.id());
                } catch (DuplicateKeyException conflict) {
                    finish(job, "REVIEW", null);
                }
            } else {
                var intent = provider.retrieve(job.purchase());
                if (job.expired() && intent.status() == Status.READY) {
                    intent = provider.cancel(job.purchase(), ProviderOperation.CANCEL.keyFor(job.paymentId()));
                }
                switch (intent.status()) {
                    case CAPTURED -> finish(job, "PAID", job.externalId());
                    case CANCELED -> finish(job, "CANCELED", job.externalId());
                    case REVIEW -> finish(job, "REVIEW", job.externalId());
                    case PROCESSING, READY -> retry(job, 5, "PROCESSED");
                }
            }
        } catch (PaymentProvider.Retry retry) {
            retry(job, 1 << Math.min(8, job.attempts()), "RETRY");
        } catch (PaymentProvider.Mismatch mismatch) {
            finish(job, "REVIEW", job.externalId());
        }
    }

    private void retry(Job job, int seconds, String outcome) {
        tx.executeWithoutResult(ignored -> {
            int won = jdbc.sql("""
                    UPDATE provider_operations SET state = 'RETRY', lease_token = NULL, lease_until = NULL,
                        next_retry_at = now() + ? * interval '1 second'
                    WHERE payment_id = ? AND operation = ? AND lease_token = ? AND lease_until > clock_timestamp()
                    """).params(seconds, job.paymentId(), job.operation(), job.leaseToken()).update();
            if (won == 1 && !job.creating()) inbox.complete(job.leaseToken(), outcome, seconds);
        });
    }

    void finish(Job job, String state, String binding) {
        tx.executeWithoutResult(ignored -> {
            var order = jdbc.sql("""
                    SELECT status, expires_at <= clock_timestamp() AS expired FROM orders WHERE id = ? FOR UPDATE
                    """).param(job.orderId()).query().singleRow();
            String previous = job.creating() ? "CREATING" : "PENDING";
            String next = state.equals("PAID") && Boolean.TRUE.equals(order.get("expired")) ? "REVIEW" : state;
            if (!"PENDING".equals(order.get("status"))) return;
            var locked = jdbc.sql("""
                    SELECT id FROM payments WHERE id = ? AND state = ?
                    AND provider_payment_id IS NOT DISTINCT FROM ? FOR UPDATE
                    """).params(job.paymentId(), previous, job.externalId()).query(UUID.class).optional();
            if (locked.isEmpty()) return;
            int won = jdbc.sql("""
                    UPDATE provider_operations SET state = ?, lease_token = NULL, lease_until = NULL
                    WHERE payment_id = ? AND operation = ? AND lease_token = ? AND lease_until > clock_timestamp()
                    """).params(next.equals("REVIEW") ? "REVIEW" : "SUCCEEDED",
                    job.paymentId(), job.operation(), job.leaseToken()).update();
            if (won == 0) return;

            jdbc.sql("UPDATE payments SET state = ?, provider_payment_id = ? WHERE id = ?")
                    .params(next, binding, job.paymentId()).update();
            jdbc.sql("UPDATE orders SET status = ? WHERE id = ?").params(next, job.orderId()).update();
            jdbc.sql("""
                    INSERT INTO payment_transitions (payment_id, previous_state, next_state, reason, correlation_id)
                    VALUES (?, ?, ?, ?, ?)
                    """).params(job.paymentId(), previous, next, "STRIPE_" + job.operation(), job.leaseToken()).update();
            if (next.equals("REVIEW")) {
                org.slf4j.LoggerFactory.getLogger(ProviderWorker.class)
                        .error("Stripe payment {} requires review, operation {}", job.paymentId(), job.operation());
            }
            if (!job.creating()) {
                inbox.complete(job.leaseToken(), next.equals("REVIEW") ? "QUARANTINED" : "PROCESSED", 0);
            }
            if (next.equals("PAID")) {
                jdbc.sql("""
                        INSERT INTO outbox(aggregate_id, version, type, schema_version, payload)
                        VALUES (?, 1, 'PaymentCaptured', 1,
                            jsonb_build_object('orderId', ?, 'paymentId', ?, 'amountMinor', ?, 'currency', ?))
                        """).params(job.orderId(), job.orderId(), job.paymentId(), job.amountMinor(), job.currency()).update();
            } else if (next.equals("PENDING")) {
                jdbc.sql("""
                        INSERT INTO provider_operations(payment_id, operation, provider_key, request_parameters)
                        VALUES (?, 'SYNC', ?, '{}')
                        """).params(job.paymentId(), "sync:" + job.paymentId()).update();
            } else if (next.equals("CANCELED")) {
                jdbc.sql("""
                        WITH released AS (DELETE FROM product_reservations WHERE order_id = ? RETURNING product_id)
                        UPDATE products SET available_units = available_units + 1
                        FROM released WHERE products.id = released.product_id AND available_units IS NOT NULL
                        """).param(job.orderId()).update();
            }
        });
    }
}
