# Payments System

A Spring Boot service that takes a studio booking from a price quote to a verified Stripe sandbox payment and a digital entitlement. PostgreSQL records the purchase. Kafka delivers the capture event to a fulfillment consumer in the same application.

**Sandbox only.** The Stripe adapter accepts test credentials. Stripe processing and Kafka delivery are disabled by default.

[Run locally](docs/local-setup.md) · [Checkout API](docs/checkout-api.md) · [Stripe webhooks](docs/stripe-webhooks.md) · [Kafka and recovery](docs/kafka-delivery.md) · [Monitoring and recovery](docs/operations.md)

## Try it

Install **JDK 27** and **Maven**, start **Docker**, then run these commands from the repository root. Check that Maven reports Java 27.

```sh
java -version
mvn -version
docker info
mvn verify
```

The tests start disposable PostgreSQL and Kafka containers and simulate Stripe locally. You can run them without Stripe credentials, a running demo or a local broker.

For a browser checkout, follow the [local setup guide](docs/local-setup.md). The seeded product is **one hour of studio time for USD 49.00**. Use the [Next.js demo](https://github.com/Adeptus-Astartes/payments-client-demo) to register, create an order and confirm a test card.

### Stripe sandbox test cards

Enter these details in the demo checkout. Use a US billing address if prompted for a ZIP code.

| Field | Successful payment | Declined payment |
| --- | --- | --- |
| Card number | `4242 4242 4242 4242` | `4000 0000 0000 0002` |
| Expiration | `12/34` | `12/34` |
| CVC | `123` | `123` |
| Postal code | `12345` | `12345` |

To test a retry, use the declined card first. Stripe returns `card_declined` with the decline code `generic_decline`. The order should remain unpaid. Retry with the successful card and wait for the payment status to reach `PAID`.

See [Stripe’s testing guide](https://docs.stripe.com/testing) for more scenarios.

## How a purchase completes

```mermaid
flowchart TD
    Buyer[Browser] -->|Session| Demo[Next.js demo]
    Demo -->|Signed buyer JWT| API[Checkout API]
    API -->|Check buyer, IP and global limits| Limits[Rate limiter]
    API -->|Reserve stock and queue creation| DB[(PostgreSQL)]
    Worker[Payment worker] -->|Claim queued work| DB
    Worker -->|Create or retrieve PaymentIntent| Stripe[Stripe sandbox]
    Buyer -->|Confirm card with Stripe.js| Stripe
    Stripe -->|Signed webhook| Inbox[Webhook endpoint]
    Inbox -->|Store event ID| DB
    Worker -->|Verify capture and save outbox event| DB
    DB --> Publisher[Outbox publisher]
    Publisher -->|PaymentCaptured| Kafka[Kafka]
    Kafka --> Consumer[Fulfillment consumer]
    Consumer -->|Recheck charge| Stripe
    Consumer -->|Record fulfillment and grant access| DB
```

1. **Quote and order.** The API creates a 30-minute quote from the catalog. Retrying order creation with the same checkout ID returns the existing order.
2. **Payment acceptance.** The API checks ownership, price and inventory. It saves the reservation, payment, creation job and idempotent response in one transaction. HTTP `202` means the request was accepted.
3. **Capture.** The worker creates a PaymentIntent with a stable provider key. The buyer confirms through Stripe.js. A webhook or polling prompts the worker to retrieve the current intent and charge. Only a verified full capture can mark the order `PAID` and write a `PaymentCaptured` outbox event.
4. **Fulfillment.** The publisher sends the event to `payments.events.v1`, keyed by order ID. Consumer group `fulfillment.v1` checks the saved event and current charge, then commits the inbox record, fulfillment and one entitlement per order line together.

**Payment and fulfillment are separate milestones.** A buyer can see `PAID` while Kafka is offline. Use the [delivery query](docs/kafka-delivery.md#verify-fulfillment) to check when the order reaches `FULFILLED` and how many grants are active.

## What happens when something fails?

| Situation | Expected behavior |
| --- | --- |
| The browser loses the submission response | Retry with the same buyer, order ID and idempotency key to recover the payment reference. |
| Stripe creates an intent but its response is lost | The worker retries with the original key and parameters. After 23 hours it stops creating and requests review. |
| A webhook arrives twice or out of order | The inbox deduplicates event IDs. The worker checks current provider state before changing the payment. |
| Kafka acknowledges a send just before the publisher crashes | The outbox lease expires and another publisher can resend the original event. The consumer deduplicates by event ID. |
| A refund or dispute invalidates capture | Verification can block fulfillment. A later reconciliation can suspend existing entitlements for review. |

## Explore the implementation

| Area | Source | Verification |
| --- | --- | --- |
| Checkout and reservations | [CheckoutService](src/main/java/com/squarebeam/payments/order/CheckoutService.java) · [PaymentService](src/main/java/com/squarebeam/payments/payment/PaymentService.java) | [Concurrent submissions](src/test/java/com/squarebeam/payments/provider/CheckoutConcurrencyTest.java) |
| Authentication and ownership | [SecurityConfiguration](src/main/java/com/squarebeam/payments/security/SecurityConfiguration.java) | [API security tests](src/test/java/com/squarebeam/payments/security/PaymentSecurityTest.java) |
| Provider verification | [StripeSandbox](src/main/java/com/squarebeam/payments/provider/StripeSandbox.java) · [ProviderWorker](src/main/java/com/squarebeam/payments/provider/ProviderWorker.java) | [Failure simulations](src/test/java/com/squarebeam/payments/provider/ProviderWorkerTest.java) |
| Event delivery | [OutboxPublisher](src/main/java/com/squarebeam/payments/delivery/OutboxPublisher.java) · [FulfillmentConsumer](src/main/java/com/squarebeam/payments/delivery/FulfillmentConsumer.java) | [Crash and replay tests](src/test/java/com/squarebeam/payments/delivery/KafkaRecoveryTest.java) |
| Persistence | [Flyway migrations](src/main/resources/db/migration) | [Delivery integration tests](src/test/java/com/squarebeam/payments/delivery/DeliveryTest.java) |

Run the reliability tests separately with `mvn -Dtest=CheckoutConcurrencyTest,ProviderWorkerTest,KafkaRecoveryTest test`. The recovery suite terminates child JVMs and pauses its own disposable Kafka container. The checkout stress tests use two Spring instances and a simulated rate limiter.

## Scope

The current flow supports one full, automatic-capture card payment per order. Delivery grants local entitlements. External shipping, subscriptions, split payments and live Stripe processing are outside this implementation.
