BEGIN READ ONLY;
-- Identifiers are for operator lookup only. Do not copy the report into public tickets.
SELECT p.id AS payment_id, p.order_id, p.state, p.provider_payment_id, p.amount_minor, p.currency,
       f.status AS fulfillment, p.created_at
FROM payments p LEFT JOIN fulfillments f ON f.payment_id = p.id
WHERE p.state = 'REVIEW' OR f.status IN ('REVIEW','BLOCKED')
ORDER BY p.created_at LIMIT 50;

SELECT payment_id, operation, state, attempts, next_retry_at, lease_until FROM provider_operations
WHERE (state IN ('READY','RETRY') AND next_retry_at < now() - interval '5 minutes')
   OR (state = 'IN_PROGRESS' AND lease_until < now() - interval '5 minutes')
ORDER BY next_retry_at LIMIT 50;

SELECT event_id, object_id, event_type, state, received_at FROM webhook_inbox
WHERE state = 'QUARANTINED' OR (state <> 'PROCESSED' AND received_at < now() - interval '5 minutes')
ORDER BY received_at LIMIT 50;

SELECT e.event_id, e.aggregate_id AS order_id, e.published_at, e.failed_at, e.attempts, e.lease_until
FROM outbox e LEFT JOIN consumer_inbox i ON i.event_id = e.event_id AND i.consumer_name = 'fulfillment.v1'
WHERE e.type = 'PaymentCaptured' AND (e.failed_at IS NOT NULL OR
      (e.created_at < now() - interval '5 minutes' AND (e.published_at IS NULL OR i.event_id IS NULL)))
ORDER BY e.created_at LIMIT 50;

SELECT topic, partition_id, record_offset, event_id, reason, failed_at
FROM delivery_failures ORDER BY failed_at DESC LIMIT 50;
COMMIT;
