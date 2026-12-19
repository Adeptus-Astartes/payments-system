package com.squarebeam.payments.provider;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.util.UUID;

record WebhookInbox(JdbcClient jdbc, String account) {
    private static final Logger log = LoggerFactory.getLogger(WebhookInbox.class);

    // Events can arrive before CREATE commits, or after a poll has finalized the order.
    void reconcileUnboundAndTerminal() {
        var quarantined = jdbc.sql("""
                WITH due AS (
                    SELECT w.event_id, CASE
                        WHEN p.state = 'PAID' THEN 'PROCESSED'
                        WHEN p.state = 'CANCELED' AND w.event_type <> 'payment_intent.succeeded' THEN 'PROCESSED'
                        WHEN p.id IS NULL AND w.attempts < 6 THEN 'RETRY'
                        ELSE 'QUARANTINED' END AS outcome
                    FROM webhook_inbox w LEFT JOIN payments p ON p.provider = w.provider
                      AND p.account = w.account AND p.environment = w.environment
                      AND p.provider_payment_id = w.object_id
                    WHERE w.provider = 'stripe' AND w.account = ? AND w.environment = 'SANDBOX'
                      AND w.state IN ('READY','RETRY') AND w.next_retry_at <= now()
                      AND (p.id IS NULL OR p.state IN ('PAID','CANCELED','REVIEW'))
                    ORDER BY w.next_retry_at LIMIT 50 FOR UPDATE OF w SKIP LOCKED
                ), updated AS (
                    UPDATE webhook_inbox w SET state = d.outcome, attempts = attempts + 1,
                        processed_at = CASE WHEN d.outcome = 'PROCESSED' THEN now() END,
                        next_retry_at = now() + interval '5 seconds'
                    FROM due d WHERE w.provider = 'stripe' AND w.account = ? AND w.environment = 'SANDBOX'
                      AND w.event_id = d.event_id RETURNING w.event_id, w.state
                ) SELECT event_id FROM updated WHERE state = 'QUARANTINED'
                """).params(account, account).query(String.class).list();
        quarantined.forEach(id -> log.error("Quarantined Stripe event {} for account {}", id, account));
    }

    // Only deliveries visible before this retrieval share its outcome. Later events wake another SYNC.
    void claim(String intent, UUID token) {
        jdbc.sql("""
                UPDATE webhook_inbox SET state = 'IN_PROGRESS', attempts = attempts + 1,
                    lease_token = ?, lease_until = now() + interval '60 seconds'
                WHERE provider = 'stripe' AND account = ? AND environment = 'SANDBOX' AND object_id = ?
                  AND (state IN ('READY','RETRY') OR (state = 'IN_PROGRESS' AND lease_until <= now()))
                """).params(token, account, intent).update();
    }

    void complete(UUID token, String outcome, int delay) {
        jdbc.sql("""
                UPDATE webhook_inbox SET state = ?, lease_token = NULL, lease_until = NULL,
                    processed_at = CASE WHEN ? = 'PROCESSED' THEN now() END,
                    next_retry_at = now() + ? * interval '1 second'
                WHERE provider = 'stripe' AND account = ? AND environment = 'SANDBOX'
                  AND state = 'IN_PROGRESS' AND lease_token = ?
                """).params(outcome, outcome, delay, account, token).update();
    }
}
