[Payments System](../README.md) / [Local setup](local-setup.md) / Webhooks

# Stripe sandbox webhooks

Keep the existing Spring sandbox key and account configuration. Use the same
sandbox in the [Stripe CLI](https://docs.stripe.com/stripe-cli) and start a
listener for this account's PaymentIntent events.

```sh
stripe login
stripe listen --events payment_intent.succeeded,payment_intent.payment_failed,payment_intent.canceled,payment_intent.processing,payment_intent.requires_action --forward-to http://127.0.0.1:8081/webhooks/stripe
```

Set `PAYMENTS_STRIPE_WEBHOOK_SECRETS` in the Spring run configuration to
the listener's `whsec_…` value and restart Spring. Keep the listener running.
Leave this variable empty to keep polling alone. With Stripe enabled, an
unconfigured endpoint returns 503 so deliveries can be retried.

For a registered HTTPS endpoint use its own signing secret and select events
from this account. The service accepts HTTP only over loopback. Keep the
clock synchronized for the five-minute signature tolerance. During secret
rotation set both endpoint secrets separated by a comma without spaces,
restart, then remove the retired secret after the overlap. Keep signing
secrets out of Git and Next.js.

## Request handling

The [webhook controller](../src/main/java/com/squarebeam/payments/provider/StripeWebhookController.java)
verifies the raw request body before reading event fields. The worker resolves
the stored provider binding and retrieves current payment and charge details.
A success notification alone cannot grant an entitlement.

| HTTP result | What to check |
| --- | --- |
| `204` | The endpoint accepted the delivery. Check processing separately below. |
| `400` | Check the signature, timestamp, account, sandbox mode and event format. |
| `403` | Use HTTPS outside loopback. |
| `413` | Request body exceeds 256 KiB. |
| `503` | Check the endpoint signing secret and service availability. |

## Verify delivery

Complete a fresh checkout. The listener should show HTTP 204. A 204 means
a supported event was stored or already present, or an unsupported event
was ignored. Check the payments database for the relevant PaymentIntent.

```sql
SELECT w.event_id, w.event_type, w.state AS delivery, p.state AS payment,
       p.order_id, o.event_id AS capture_event
FROM webhook_inbox w
LEFT JOIN payments p ON (p.provider, p.account, p.environment, p.provider_payment_id)
                     = (w.provider, w.account, w.environment, w.object_id)
LEFT JOIN outbox o ON o.aggregate_id = p.order_id AND o.type = 'PaymentCaptured'
WHERE w.provider = 'stripe' AND w.environment = 'SANDBOX'
ORDER BY w.received_at DESC LIMIT 10;
```

For success expect PROCESSED, PAID and a single capture event ID per order.
Polling can complete payment before the webhook arrives. A synthetic Stripe
CLI trigger creates an unrelated object and cannot pay a local order.
Unmatched events retry for about 30 seconds before quarantine. For
QUARANTINED or REVIEW, check the logged identifiers, account, binding,
amount, currency, charge, refunds and disputes in the Stripe sandbox before
taking action. See [Kafka delivery](kafka-delivery.md) to trace the capture through fulfillment.
