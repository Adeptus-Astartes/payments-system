[Payments System](../README.md) / [Local setup](local-setup.md) / Kafka

# Kafka delivery for the Stripe sandbox

Delivery defaults to off. Enabling it consumes existing unpublished captures
for the configured Stripe sandbox account as well as new ones. The studio
session is a local entitlement per order line. No shipping or external
credit provider is called.

## Event contract

The [publisher](../src/main/java/com/squarebeam/payments/delivery/OutboxPublisher.java)
sends one event type, `PaymentCaptured`, to `payments.events.v1`. Kafka uses
the order UUID as the record key. This example shows the JSON value.

```json
{
  "eventId": "dcdebece-1029-4c87-89d1-1b9fbafc7271",
  "orderId": "b94cc24a-f826-4efb-8b31-edc3c82cdb86",
  "paymentId": "1c812bb2-f17a-45c4-a175-05d4f4f0e2d3",
  "amountMinor": 4900,
  "currency": "USD",
  "version": 1,
  "schemaVersion": 1,
  "type": "PaymentCaptured"
}
```

The [consumer](../src/main/java/com/squarebeam/payments/delivery/FulfillmentConsumer.java)
runs in the same Spring application. It matches the key, event ID, amounts
and versions against PostgreSQL and checks the latest Stripe charge. A
record copied into Kafka without a corresponding committed purchase cannot
grant access. For the `fulfillment.v1` group, the combination of consumer
name and event ID identifies a completed delivery across restarts.

## Local setup

Keep the existing PostgreSQL, JWT, rate limiter and Stripe configuration
including `PAYMENTS_STRIPE_ENABLED=true`. If you already have a broker, use
its loopback address and create the topic there. Otherwise run the following
commands with Docker. Wait for Kafka to start before creating the topic.

```sh
docker run -d --name payments-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.4.0
docker exec payments-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic payments.events.v1 --partitions 2 --replication-factor 1
```

Set these Spring environment variables and restart the service.

```dotenv
PAYMENTS_DELIVERY_ENABLED=true
PAYMENTS_KAFKA_LOCAL=true
PAYMENTS_KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

### Inspect messages in Kafka UI

On Docker Desktop with the local broker above, start the
[read-only dashboard](../compose.kafka-ui.yaml) from the backend repository.

```sh
docker compose -f compose.kafka-ui.yaml up -d
```

Open [Kafka UI](http://localhost:8082) and select **payments → Topics →
payments.events.v1 → Messages**. Match the message key to the order ID.
Under **Consumers**, inspect `fulfillment.v1` for lag. Zero lag means the
consumer has caught up. Check the database for the actual fulfillment outcome.

Stop the dashboard and its local relay with
`docker compose -f compose.kafka-ui.yaml down`. The standalone broker stays up.

## Verify fulfillment

Complete a sandbox checkout. PAID indicates verified payment. Fulfillment
happens asynchronously. Inspect the payments database with this query.

```sql
SELECT e.aggregate_id AS order_id, e.event_id, e.published_at, e.failed_at,
       i.processed_at, f.status, count(t.line_number) FILTER (WHERE t.revoked_at IS NULL) AS active_grants
FROM outbox e
LEFT JOIN consumer_inbox i ON i.event_id = e.event_id AND i.consumer_name = 'fulfillment.v1'
LEFT JOIN fulfillments f ON f.order_id = e.aggregate_id
LEFT JOIN entitlements t ON t.order_id = e.aggregate_id
WHERE e.type = 'PaymentCaptured'
GROUP BY e.event_id, i.processed_at, f.status
ORDER BY e.created_at DESC LIMIT 10;
```

Expect a publication time, a processing time, FULFILLED and one active grant
for a single-line order. The order ID is the Kafka key. Retain the outbox
through consumption and the replay window. Keep inbox entries and business
uniqueness constraints across replays.

If PostgreSQL reports that `failed_at` is missing, verify the connection and
the [V6 migration](../src/main/resources/db/migration/V6__delivery.sql).

```sql
SELECT current_database(), current_schema();
SELECT version, script, success FROM flyway_schema_history ORDER BY installed_rank;
```

The payments database uses port 5432. The demo identity database uses port
5433. If V6 is pending, start the current Spring service against that database.
Refresh the SQL client's schema cache after migration.

## Secured broker

Leave local mode off. Set the bootstrap servers and provide the paths to
JKS files in `PAYMENTS_KAFKA_KEYSTORE` and `PAYMENTS_KAFKA_TRUSTSTORE`.
Inject `PAYMENTS_KAFKA_KEYSTORE_PASSWORD`, `PAYMENTS_KAFKA_KEY_PASSWORD`
and `PAYMENTS_KAFKA_TRUSTSTORE_PASSWORD` from your secret store.
Require client certificates on the broker, verify hostnames and restrict
the service principal to Read, Write and Describe for `payments.events.v1`
and Read for the `fulfillment.v1` group. Provision the topic administratively.
Use separate brokers or ACL boundaries for different sandbox environments.
Do not share this group across accounts. See [Kafka ACLs](https://kafka.apache.org/41/security/authorization-and-acls/).

## Recovery

- Publication uses a 60-second lease and records success after broker
  acknowledgment. Ten failed sends park the row with `failed_at` set.
- The consumer validates the saved event and asks Stripe to recheck the
  charge. It commits the inbox record, fulfillment and grants together
  before returning. Duplicate events cannot create another grant.
- Invalid events go directly to `delivery_failures`. Transient consumer
  errors get five retries with jitter before the record is parked. If the
  failure cannot be saved, consumption retries. Investigate using the topic,
  partition, offset and reason. Treat incoming identifiers as untrusted.
- After resolving a publication or consumer failure, verify the original
  capture against Stripe, the order and the outbox. In psql set the event
  ID with `\set event_id 'original-uuid'` and requeue the original row.

```sql
UPDATE outbox e
SET failed_at = NULL, published_at = NULL, attempts = 0, next_attempt_at = now()
WHERE e.event_id = :'event_id'::uuid AND e.lease_token IS NULL
  AND e.type = 'PaymentCaptured'
  AND NOT EXISTS (SELECT 1 FROM consumer_inbox i
                  WHERE i.consumer_name = 'fulfillment.v1' AND i.event_id = e.event_id)
RETURNING event_id;
```

Do not remove inbox entries to override a BLOCKED or REVIEW decision.
A failed eligibility check blocks a new grant. Daily rechecks suspend grants
that no longer have verified capture, including refunds and disputes.
Provider request failures during rechecks leave grants unchanged and retry
after five minutes. Investigate affected orders manually before restoring
access. A separate paginated sandbox charge scan reports unmatched captures.
The existing provider worker continues to poll pending payments.

Route application warnings and errors to operations. Monitor dead letters,
signature failures, unmatched captures, review cases, publication or delivery
older than five minutes, overdue provider operations and lag above 100 records.
Broker credentials, ACLs and external alert routing are deployment settings.

## Automated verification

Run `mvn verify` with JDK 27 and Docker available. The integration suite uses
two Spring instances, Kafka and PostgreSQL containers and a stub payment
provider. It does not need Stripe credentials.
