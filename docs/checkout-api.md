[Payments System](../README.md) / Checkout API

# Checkout API

The Spring API listens on `http://127.0.0.1:8081` by default. The [Next.js demo](https://github.com/Adeptus-Astartes/payments-client-demo) forwards browser requests from `/api` to `/v1` using the signed-in buyer's identity. It rewrites the returned status URL to its own origin.

## Authentication and request format

All `/v1` routes require `Authorization: Bearer <token>`. Spring validates the RS256 signature, issuer, audience, expiration and UUID subject. Each buyer can access only their own checkout, order and payment. The limiter checks the user, client IP and shared tenant before the controller runs.

POST requests below require `Content-Type: application/json` and exactly one string field. The server rejects duplicate fields, trailing JSON and extra fields such as a client-supplied price. Amounts are integer minor units, so `4900` USD means $49.00.

| Method and path | Request | Success |
| --- | --- | --- |
| `POST /v1/checkouts` | `{"productId":"studio-hour"}` | `201` with checkout ID, description, total, currency and expiry |
| `GET /v1/checkouts/{id}` | Checkout ID | `200` with the quote and any existing order ID |
| `POST /v1/orders` | `{"checkoutId":"<uuid>"}` | `200` with the order ID, including on retry |
| `GET /v1/orders/{id}` | Order ID | `200` with the order summary, status and any payment ID |
| `POST /v1/payments` | `{"orderId":"<uuid>"}` and one UUIDv4 `Idempotency-Key` header | `202` with the payment ID and status URL |
| `GET /v1/payments/{id}` | Payment ID | `200` with payment ID and status |
| `GET /v1/payments/{id}/checkout` | Active, buyer-owned payment with Stripe enabled | `200` with the PaymentIntent client secret and `Cache-Control: no-store` |

`GET /actuator/health` is public. Stripe sends signed events to [POST /webhooks/stripe](stripe-webhooks.md) using its own authentication scheme.

## Example payment submission

After creating the order, generate a UUIDv4 once for the logical payment submission. Keep it across timeouts and reloads.

```http
POST /v1/payments HTTP/1.1
Host: localhost:8081
Authorization: Bearer <buyer-token>
Content-Type: application/json
Idempotency-Key: 8efe1171-d442-4836-b19d-be5eef10a637

{"orderId":"b94cc24a-f826-4efb-8b31-edc3c82cdb86"}
```

The API returns HTTP `202 Accepted` after the local transaction commits.

```json
{
  "paymentId": "1c812bb2-f17a-45c4-a175-05d4f4f0e2d3",
  "statusUrl": "/v1/payments/1c812bb2-f17a-45c4-a175-05d4f4f0e2d3"
}
```

Poll the returned URL with the same buyer identity. A successful status read looks like this while the buyer is entering card details.

```json
{
  "paymentId": "1c812bb2-f17a-45c4-a175-05d4f4f0e2d3",
  "status": "PENDING"
}
```

## Payment states

| Status | Meaning | Client action |
| --- | --- | --- |
| `CREATING` | A job is waiting for a provider binding. | Poll with backoff. Check the worker if this persists. |
| `PENDING` | Buyer confirmation or provider processing is in progress. | Confirm through Stripe.js when checkout is available, then poll. |
| `PAID` | The service verified full capture and saved the outbox event. | Stop polling. Fulfillment proceeds asynchronously when enabled. |
| `CANCELED` | The payment can no longer complete. | Start a new checkout if the buyer wants to try again. |
| `REVIEW` | The outcome is ambiguous or conflicts with the order. | Stop automatic retries and investigate before taking another payment. |

The client secret belongs only to the buyer completing that intent. Keep it out of URLs, logs and persistent storage. The Stripe secret API key stays in Spring.

## Retry decisions

- **Connection loss or timeout** — Resubmit the same buyer, order ID and key. The server can return the original reference even after the order closes.
- **400 or 415** — Check JSON, field names, UUIDs, content type and the single idempotency header.
- **401 or 404** — Check authentication and resource ownership. The checkout secret endpoint also requires a pending, unexpired purchase.
- **409** — `IDEMPOTENCY_KEY_REUSED` means the key was used for another order. For `STALE_QUOTE` or `INVENTORY_UNAVAILABLE`, review the quote and availability. For `ORDER_CLOSED`, reload the existing order. A conflict at the client secret endpoint means the intent is no longer ready for that request.
- **429 or 503** — Honor `Retry-After` when present. Retry transient failures with backoff and reuse the original submission key.

See [request parsing](../src/main/java/com/squarebeam/payments/api/CheckoutRequest.java), [idempotency storage](../src/main/java/com/squarebeam/payments/idempotency/ApiRequestRepository.java) and [the payment controller](../src/main/java/com/squarebeam/payments/payment/PaymentController.java).
