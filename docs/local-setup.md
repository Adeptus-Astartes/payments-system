[Payments System](../README.md) / Local setup

# Run a sandbox checkout

Use this guide to run the browser demo and the Spring API together. For automated tests alone, run `mvn verify` in the backend repository with JDK 27, Maven and Docker.

| Component | Local address | When needed |
| --- | --- | --- |
| Next.js demo and JWT issuer | [localhost:3000](http://localhost:3000) | Browser checkout |
| Demo identity database | `127.0.0.1:5433` | Registration and sessions |
| Rate limiter | `127.0.0.1:8080` | Authenticated API calls |
| Spring API | [localhost:8081](http://localhost:8081/actuator/health) | Checkout and payment processing |
| Payments database | `127.0.0.1:5432` | Orders, payments and entitlements |
| Kafka broker | `localhost:9092` | Asynchronous fulfillment |
| Read-only Kafka UI | [localhost:8082](http://localhost:8082) | Optional inspection |

For Grafana and Prometheus, follow [monitoring and recovery](operations.md) alongside steps 1 and 4. With monitoring enabled, health moves to port 9081.

## 1. Start the rate limiter

In a checkout of [distributed-rate-limiter](https://github.com/Adeptus-Astartes/distributed-rate-limiter), install the prerequisites from its README and run the standalone Redis and Go service.

```sh
task up
task run
```

Leave it running. The standalone setup keeps port 3000 available for Next.js. The API expects the `per-user`, `per-ip` and `global` rules. An unavailable or incompatible limiter causes HTTP `503`.

## 2. Configure the demo

In [payments-client-demo](https://github.com/Adeptus-Astartes/payments-client-demo), follow its local development and JWT setup instructions. Use Node.js 24 and Docker Compose. Keep the demo's identity database separate from the payments database.

```sh
npm ci
cp -n .env.example .env
```

Set the following in the demo's ignored `.env` file. Generate the authentication secret and RSA signing key using the [demo instructions](https://github.com/Adeptus-Astartes/payments-client-demo#payments-jwts).

| Variable | Value |
| --- | --- |
| `BETTER_AUTH_URL` | `http://localhost:3000` |
| `BETTER_AUTH_SECRET` | A private random value generated with `openssl rand -hex 32` |
| `PAYMENTS_JWT_PRIVATE_KEY` | Base64-encoded PKCS#8 DER signing key |
| `PAYMENTS_JWT_AUDIENCE` | `payments` |
| `PAYMENTS_API_URL` | `http://127.0.0.1:8081` |
| `NEXT_PUBLIC_STRIPE_PUBLISHABLE_KEY` | The `pk_test_` key from your [Stripe sandbox](https://docs.stripe.com/keys) |

```sh
docker compose up -d --wait identity-db
npm run db:migrate
npm run dev
```

Open [the discovery document](http://localhost:3000/.well-known/openid-configuration) and check that its issuer matches the URL above. Use `localhost` consistently for the browser and issuer.

## 3. Start the payments database

In a separate terminal in the backend repository, configure a new local database. If you already have one, skip the Docker command and supply the matching connection settings instead. Keep passwords and Stripe secrets in the Spring run configuration or a local secret manager.

```sh
export PAYMENTS_DB_URL=jdbc:postgresql://127.0.0.1:5432/payments
export PAYMENTS_DB_USER=payments
export PAYMENTS_DB_PASSWORD="$(openssl rand -hex 24)"
docker run -d --name payments-postgres \
  -p 127.0.0.1:5432:5432 \
  -e POSTGRES_DB=payments -e POSTGRES_USER="$PAYMENTS_DB_USER" \
  -e POSTGRES_PASSWORD="$PAYMENTS_DB_PASSWORD" \
  -v payments-data:/var/lib/postgresql/data postgres:17-alpine
docker exec payments-postgres pg_isready -U payments -d payments
```

Wait for PostgreSQL to accept connections. Keep this terminal open for the next step. Save the generated database password securely for later restarts. An existing database volume keeps its original password.

## 4. Start Spring Boot

Set `PAYMENTS_STRIPE_SECRET` to the sandbox's `sk_test_` key and `PAYMENTS_SANDBOX_ACCOUNT` to the matching `acct_` ID in the backend environment. Spring verifies the account against Stripe. The signing key for webhooks is a separate value.

If you have the secret in your shell environment, the following command prints the account ID using `curl` and `jq`. Keep the key out of command history and disable shell tracing.

```sh
printf 'Authorization: Bearer %s\n' "$PAYMENTS_STRIPE_SECRET" |
  curl -fsS -H @- https://api.stripe.com/v1/account |
  jq -er '.id'
```

```sh
export PAYMENTS_JWT_ISSUER_URI=http://localhost:3000
export PAYMENTS_JWT_AUDIENCE=payments
export PAYMENTS_RATE_LIMIT_URL=http://127.0.0.1:8080
export PAYMENTS_STRIPE_ENABLED=true
mvn spring-boot:run
```

Spring applies [Flyway migrations](../src/main/resources/db/migration) at startup. Check [application health](http://127.0.0.1:8081/actuator/health). The backend reads [environment variables](../src/main/resources/application.yml) from its process. When running in an IDE, put them in the Spring run configuration.

To explore only quotes, orders and payment acceptance, omit the Stripe settings and leave `PAYMENTS_STRIPE_ENABLED=false`. The worker stays off and payments stay in `CREATING`. Start a fresh checkout after switching from the default `demo` account to a real sandbox account.

## 5. Confirm a payment

1. Visit [the demo](http://localhost:3000), register or sign in, and select the studio session.
2. Review the USD 49.00 quote, create the order and select **Pay**.
3. Enter the [test card](https://docs.stripe.com/testing) `4242 4242 4242 4242`, a future expiry and any three-digit CVC. Select **Confirm test payment**.
4. Wait for **Paid**. If polling pauses, refresh the same order. Check the PaymentIntent in the same Stripe sandbox.

Polling works without a webhook listener. To test signed deliveries, follow [Stripe webhooks](stripe-webhooks.md). To grant entitlements and inspect messages, enable [Kafka delivery](kafka-delivery.md).

## Troubleshooting

| Symptom | Check |
| --- | --- |
| HTTP `401` | Compare the issuer, audience and discovery URL. Verify that Spring can reach the demo's public key endpoint. |
| HTTP `429` or `503` on checkout | Respect `Retry-After` on throttled requests. Check the limiter and its Redis dependency for service failures. |
| Stuck in `CREATING` | Check the worker flag and payment account. Look for an overdue CREATE job or a retry in `provider_operations`. |
| No card form | Confirm the demo has a sandbox publishable key and restart Next.js. Rebuild if using a production build. |
| `PAID` with no entitlement | Check the [outbox and consumer](kafka-delivery.md#verify-fulfillment). Kafka delivery is off by default. |
