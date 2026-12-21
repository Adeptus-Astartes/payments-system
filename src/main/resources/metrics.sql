-- Shared database gauges. Use max across replicas, never sum the same snapshot.
WITH purchases AS (
    SELECT id, order_id, state, created_at FROM payments
    WHERE account = :account AND provider = 'stripe' AND environment = 'SANDBOX'
), recent AS (
    SELECT t.next_state, extract(epoch FROM t.occurred_at - p.created_at) AS seconds
    FROM payment_transitions t JOIN purchases p ON p.id = t.payment_id
    WHERE t.occurred_at >= now() - interval '15 minutes'
), deliveries AS (
    SELECT e.created_at, e.failed_at, e.published_at, i.processed_at
    FROM outbox e JOIN purchases p ON p.order_id = e.aggregate_id
    LEFT JOIN consumer_inbox i ON i.event_id = e.event_id AND i.consumer_name = 'fulfillment.v1'
    WHERE e.type = 'PaymentCaptured' AND (e.published_at IS NULL OR i.event_id IS NULL)
)
SELECT * FROM (
    SELECT count(*) FILTER (WHERE state = 'CREATING') AS creating,
           count(*) FILTER (WHERE state = 'PENDING') AS pending,
           count(*) FILTER (WHERE state = 'REVIEW') AS review
    FROM purchases
) states CROSS JOIN (
    SELECT count(*) FILTER (WHERE next_state = 'PAID') AS paid_15m,
           count(*) FILTER (WHERE next_state = 'CANCELED') AS canceled_15m,
           count(*) FILTER (WHERE next_state = 'REVIEW') AS review_15m,
           coalesce(percentile_cont(0.95) WITHIN GROUP (ORDER BY seconds)
                    FILTER (WHERE next_state = 'PAID'), 0) AS capture_p95_seconds
    FROM recent
) outcomes CROSS JOIN (
    SELECT count(*) FILTER (WHERE event_type = 'payment_intent.payment_failed'
                           AND received_at >= now() - interval '15 minutes') AS failed_attempts_15m,
           count(*) FILTER (WHERE state = 'QUARANTINED') AS webhook_quarantined,
           count(*) FILTER (WHERE state IN ('READY','RETRY','IN_PROGRESS')
                           AND received_at < now() - interval '5 minutes') AS webhook_overdue
    FROM webhook_inbox WHERE provider = 'stripe' AND environment = 'SANDBOX' AND account = :account
) webhooks CROSS JOIN (
    SELECT count(*) FILTER (WHERE published_at IS NULL) AS outbox_pending,
           count(*) FILTER (WHERE failed_at IS NOT NULL) AS outbox_parked,
           coalesce(extract(epoch FROM now() - min(created_at) FILTER (WHERE published_at IS NULL)), 0) AS outbox_oldest_seconds,
           coalesce(extract(epoch FROM now() - min(created_at) FILTER (WHERE processed_at IS NULL)), 0) AS delivery_oldest_seconds
    FROM deliveries
) backlog CROSS JOIN (
    SELECT count(*) AS provider_overdue
    FROM provider_operations op JOIN purchases p ON p.id = op.payment_id
    WHERE (op.state IN ('READY','RETRY') AND op.next_retry_at < now() - interval '5 minutes')
       OR (op.state = 'IN_PROGRESS' AND op.lease_until < now() - interval '5 minutes')
) jobs CROSS JOIN (
    SELECT count(*) FILTER (WHERE f.status IN ('REVIEW','BLOCKED')) AS fulfillment_blocked,
           count(*) FILTER (WHERE f.status = 'FULFILLED') AS fulfilled
    FROM fulfillments f JOIN purchases p ON p.id = f.payment_id
) grants CROSS JOIN (
    -- Invalid Kafka records may lack an event ID. This is a database-wide signal.
    SELECT count(*) AS dead_letters_15m FROM delivery_failures
    WHERE failed_at >= now() - interval '15 minutes'
) failures
