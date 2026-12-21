BEGIN READ ONLY;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM flyway_schema_history WHERE version = '6' AND success)
        OR EXISTS (SELECT 1 FROM flyway_schema_history WHERE NOT success) THEN
        RAISE EXCEPTION 'Missing V6 or failed migration';
    END IF;
    IF EXISTS (
        SELECT 1 FROM orders o LEFT JOIN payments p ON p.order_id = o.id
        WHERE (o.status = 'PAID') IS DISTINCT FROM coalesce(p.state = 'PAID', false)
    ) THEN
        RAISE EXCEPTION 'Order and payment disagree on capture';
    END IF;
    IF EXISTS (
        SELECT 1 FROM payments p
        WHERE p.state = 'PAID'
          AND NOT EXISTS (SELECT 1 FROM outbox e WHERE e.aggregate_id = p.order_id AND e.type = 'PaymentCaptured')
          AND NOT EXISTS (SELECT 1 FROM fulfillments f WHERE f.payment_id = p.id)
    ) THEN
        RAISE EXCEPTION 'Paid order has neither capture event nor fulfillment';
    END IF;
    IF EXISTS (
        SELECT 1 FROM outbox e LEFT JOIN payments p ON p.order_id = e.aggregate_id
        WHERE e.type = 'PaymentCaptured' AND (p.state IS DISTINCT FROM 'PAID'
            OR e.payload IS DISTINCT FROM jsonb_build_object('orderId', e.aggregate_id, 'paymentId', p.id,
                'amountMinor', p.amount_minor, 'currency', p.currency))
    ) THEN
        RAISE EXCEPTION 'Capture event does not match the paid order';
    END IF;
    IF EXISTS (
        SELECT 1 FROM fulfillments f JOIN orders o ON o.id = f.order_id
        LEFT JOIN entitlements t ON t.order_id = f.order_id AND t.revoked_at IS NULL
        GROUP BY f.order_id, f.status, o.status, o.line_items
        HAVING (f.status = 'FULFILLED' AND (o.status <> 'PAID' OR count(t.line_number) <> jsonb_array_length(o.line_items)))
            OR (f.status <> 'FULFILLED' AND count(t.line_number) > 0)
    ) THEN
        RAISE EXCEPTION 'Active entitlements do not match fulfillment';
    END IF;
    IF EXISTS (
        SELECT 1 FROM consumer_inbox i JOIN outbox e ON e.event_id = i.event_id
        LEFT JOIN fulfillments f ON f.order_id = e.aggregate_id
        WHERE i.consumer_name = 'fulfillment.v1' AND e.type = 'PaymentCaptured' AND f.order_id IS NULL
    ) THEN
        RAISE EXCEPTION 'Processed capture missing fulfillment';
    END IF;
END $$;
SELECT (SELECT count(*) FROM orders) AS orders,
       (SELECT count(*) FROM payments) AS payments,
       (SELECT count(*) FROM outbox WHERE published_at IS NULL) AS unpublished,
       (SELECT count(*) FROM fulfillments) AS fulfillments,
       (SELECT count(*) FROM entitlements WHERE revoked_at IS NULL) AS active_grants;
COMMIT;
