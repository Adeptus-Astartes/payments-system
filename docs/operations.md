[Payments System](../README.md) / Operations

# Monitor and recover a sandbox checkout

## Start the shared stack

Clone [payments-platform-infra](https://github.com/Adeptus-Astartes/payments-platform-infra) beside this checkout. From that repository, with Docker Desktop and Task installed, run

```sh
task check
task up
```

Look for **Enabled payments monitoring**. The platform mounts [dashboards](../observability/dashboards) and [alert rules and tests](../observability/alerts) read-only. For a different checkout location export `PAYMENTS_PATH` with its absolute path before running the tasks.

Follow [local setup](local-setup.md). For optional limiter telemetry in step 1, use `task run-otel` in place of `task run` after starting Redis. The limiter's standalone monitoring stack uses overlapping ports, so leave it stopped.

In step 4, keep your normal database, JWT, Stripe and Kafka settings. Start Spring in the payments repository with the monitoring profile.

```sh
mvn spring-boot:run -Dspring-boot.run.profiles=observability
```

The API stays on 8081. Health moves to [9081](http://127.0.0.1:9081/actuator/health) and [Prometheus metrics](http://127.0.0.1:9081/actuator/prometheus) are available on loopback. Docker Desktop must reach this listener through `host.docker.internal`. If you change `PAYMENTS_MANAGEMENT_PORT`, update the target in the infrastructure repository at `prometheus/payments.scrape.yaml` and restart Prometheus. Keep these unauthenticated services private.

1. Check that the payments target is UP in [Prometheus](http://127.0.0.1:9090/targets).
2. Open [Grafana](http://127.0.0.1:3001/) and confirm the database snapshot age stays below 90 seconds. Prometheus scrapes every 10 seconds. Spring refreshes database gauges every 15 seconds. Stale gauges retain the last successful reading.
3. Complete a sandbox purchase. Check the paid count and capture latency, then [verify fulfillment](kafka-delivery.md#verify-fulfillment) with delivery enabled. Failed attempts count distinct failure webhook events. A later successful retry can contribute to both counts. Capture latency measures payment creation to the verified paid transition.
4. Check [rules](http://127.0.0.1:9090/alerts) and [Alertmanager](http://127.0.0.1:9093/). In an idle sandbox stop Spring for 90 seconds, confirm **PaymentsUnavailable**, restart and verify resolution. The default receiver is local only. For external delivery, set `PAYMENTS_ALERTMANAGER_CONFIG` to an absolute path to a private Alertmanager configuration, rerun the check and startup tasks and confirm receipt and resolution with the intended destination.

Database counts cover the configured Stripe sandbox account except dead letters, which may have no valid account. Take the maximum across replicas sharing one database. Signature failures and unmatched audit observations are per-process counters. Stripe and delivery stay off until separately configured. No lag sample can mean the Kafka listener has no assignment. Check broker and consumer health before interpreting an empty panel.

Use `task stop` in `payments-platform-infra` to stop monitoring. Redis and the host processes stay running.

## Investigate an alert

Run `scripts/payments-recovery.sh inspect` in the payments checkout. It runs read-only queries across the database, up to 50 rows per section. The default container is `payments-postgres`. Override `PAYMENTS_POSTGRES_CONTAINER` if needed. Keep identifiers in a private incident record.

| Signal | Operator action |
| --- | --- |
| Missing scrape or stale snapshot | Check Spring, port mapping, scheduled query logs, database connectivity and migrations. Restore visibility first. |
| Overdue provider job or webhook | Check worker settings, leases, credentials and Stripe availability. Allow retries with the original provider key. For signature failures check the raw body, clock and [secret rotation](stripe-webhooks.md). |
| Unmatched capture, review, quarantine or blocked access | Use the audit log charge ID or report reference to compare the sandbox merchant, intent, order metadata, amount, currency, captured amount, refunds and disputes. Hold access while any discrepancy remains. |
| Parked publication, dead letter, lag or delayed fulfillment | Check broker connectivity, partition offsets, the original outbox row and the fulfillment inbox. Fix the cause before [replaying the original event](kafka-delivery.md#recovery). Confirm one fulfillment and one active grant per eligible line. |

Record the evidence, owner, decision and follow-up checks. Escalate ambiguous charges to the merchant for investigation or compensation. Never force PAID, delete inbox records or grant access by hand. The report cannot resolve a review case. Validate the provider result and local state before closing the incident, even if a rolling alert has expired.

## Back up and rehearse a restore

Use a private directory outside the checkout. The archive contains payment data and is unencrypted. Protect it at rest. Each backup needs a fresh filename.

```sh
archive="$HOME/payments-$(date +%Y%m%d-%H%M%S).dump"
scripts/payments-recovery.sh backup "$archive"
scripts/payments-recovery.sh drill "$archive"
```

The drill restores a trusted dump into a new network-isolated PostgreSQL 17 container and removes it on exit. It checks migration history, capture consistency, saved event payloads, processed captures and grants. Compare the printed counts with the expected recovery point. The dump excludes the identity database, secrets, Kafka offsets and Stripe activity.

For an actual recovery, pause checkout and all workers. Preserve the current database, rehearse the archive and restore into a **fresh empty** payments database. With the new container and database user configured, run the following against that new instance.

```sh
docker exec -i "${NEW_CONTAINER:?}" pg_restore --exit-on-error --single-transaction \
  --no-owner --no-acl -U "${NEW_USER:?}" -d "${NEW_DATABASE:?}" < "$archive"
docker exec -i "$NEW_CONTAINER" psql -X -v ON_ERROR_STOP=1 \
  -U "$NEW_USER" -d "$NEW_DATABASE" < scripts/verify-restore.sql
PAYMENTS_POSTGRES_CONTAINER="$NEW_CONTAINER" scripts/payments-recovery.sh inspect
```

Before switching traffic, reconcile changes since the backup against Stripe and retained Kafka records. Check for captures missing locally, lost inbox entries, refunds and grants. Offsets may be ahead of the restored database. Resolve discrepancies before enabling workers, replay only verified original events and check for duplicate effects. Keep the old database available for rollback until the checks pass.
