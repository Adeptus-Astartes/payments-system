package com.squarebeam.payments.delivery;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

class OutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private final JdbcClient jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final String account;

    OutboxPublisher(JdbcClient jdbc, KafkaTemplate<String, String> kafka, String account) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.account = account;
    }

    record Claim(UUID eventId, UUID orderId, UUID paymentId, long amountMinor, String currency,
                 long version, int schemaVersion, String type, UUID leaseToken, int attempts, boolean valid) {
        Capture event() {
            return new Capture(eventId, orderId, paymentId, amountMinor, currency, version, schemaVersion, type);
        }
    }

    // One autocommitted claim. Never hold the database lock while waiting for the broker.
    Claim claim() {
        return jdbc.sql("""
                WITH due AS (
                    SELECT e.event_id, p.id, p.amount_minor, p.currency,
                        e.payload = jsonb_build_object('orderId', e.aggregate_id, 'paymentId', p.id,
                            'amountMinor', p.amount_minor, 'currency', p.currency) AS valid
                    FROM outbox e JOIN payments p ON p.order_id = e.aggregate_id
                    WHERE e.published_at IS NULL AND e.failed_at IS NULL AND e.type = :type
                      AND p.account = :account AND p.environment = 'SANDBOX' AND p.provider = 'stripe'
                      AND e.next_attempt_at <= now() AND (e.lease_until IS NULL OR e.lease_until <= now())
                    ORDER BY e.next_attempt_at, e.created_at LIMIT 1 FOR UPDATE OF e SKIP LOCKED
                )
                UPDATE outbox e SET lease_token = gen_random_uuid(), lease_until = now() + interval '60 seconds',
                    attempts = attempts + 1
                FROM due WHERE e.event_id = due.event_id
                RETURNING e.event_id, e.aggregate_id AS order_id, due.id AS payment_id,
                    due.amount_minor, due.currency,
                    version, schema_version, type, lease_token, attempts, due.valid
                """).param("type", Capture.TYPE).param("account", account).query(Claim.class).optional().orElse(null);
    }

    @Scheduled(fixedDelay = 250)
    public void publish() {
        var job = claim();
        if (job == null) return;
        if (!job.valid() || job.schemaVersion() != 1 || job.version() != 1) {
            retry(job);
            return;
        }
        try {
            kafka.send(Capture.TOPIC, job.orderId().toString(), job.event().encode()).get(25, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return;
        } catch (Exception failure) {
            retry(job);
            return;
        }
        acknowledge(job);
    }

    void acknowledge(Claim job) {
        jdbc.sql("""
                UPDATE outbox SET published_at = now(), lease_token = NULL, lease_until = NULL
                WHERE event_id = ? AND lease_token = ? AND lease_until > clock_timestamp()
                """).params(job.eventId(), job.leaseToken()).update();
    }

    void retry(Claim job) {
        long delay = ThreadLocalRandom.current().nextLong(1, 1L << Math.min(job.attempts(), 8));
        int updated = jdbc.sql("""
                UPDATE outbox SET next_attempt_at = now() + ? * interval '1 second',
                    failed_at = CASE WHEN attempts >= 10 THEN now() END, lease_token = NULL, lease_until = NULL
                WHERE event_id = ? AND lease_token = ? AND lease_until > clock_timestamp()
                """).params(delay, job.eventId(), job.leaseToken()).update();
        if (updated != 0) log.warn("Kafka publication failed for event {} on attempt {}", job.eventId(), job.attempts());
        if (updated != 0 && job.attempts() >= 10) log.error("Outbox event {} requires replay", job.eventId());
    }
}
