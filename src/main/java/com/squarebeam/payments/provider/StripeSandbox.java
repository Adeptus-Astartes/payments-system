package com.squarebeam.payments.provider;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Locale;

final class StripeSandbox implements PaymentProvider, AutoCloseable {
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(4)).build();
    private final JsonMapper json = JsonMapper.builder().build();
    private final String secret;
    private final URI base;
    private final String account;
    private volatile boolean verified;

    StripeSandbox(String secret, String account, URI base) {
        if (!secret.startsWith("sk_test_") || !account.matches("acct_[a-zA-Z0-9]+")) {
            throw new IllegalArgumentException("Stripe requires a test secret and sandbox account ID");
        }
        this.secret = secret;
        this.base = base;
        this.account = account;
    }

    private JsonNode request(String path, String key, String body) {
        var builder = HttpRequest.newBuilder(base.resolve("/v1/" + path))
                .timeout(Duration.ofSeconds(8))
                .header("Stripe-Version", "2024-06-20")
                .header("Authorization", "Bearer " + secret);
        if (key != null) {
            builder.header("Content-Type", "application/x-www-form-urlencoded")
                    .header("Idempotency-Key", key).POST(HttpRequest.BodyPublishers.ofString(body));
        }
        try {
            var response = http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
            int status = response.statusCode();
            if (status == 409 || status == 429 || status >= 500) throw new Retry();
            if (status != 200) throw new Mismatch();
            return json.readTree(response.body());
        } catch (IOException | tools.jackson.core.JacksonException e) {
            throw new Retry();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new Retry();
        }
    }

    private void verifyAccount() {
        if (!verified) {
            if (!account.equals(request("account", null, null).path("id").asString(""))) throw new Mismatch();
            verified = true;
        }
    }

    JsonNode charges(String after) {
        verifyAccount();
        if (after != null && !after.matches("ch_[a-zA-Z0-9]+")) throw new Mismatch();
        return request("charges?limit=100" + (after == null ? "" : "&starting_after=" + after), null, null);
    }

    @Override public Intent create(Purchase p, String key) {
        verifyAccount();
        String body = "amount=" + p.amountMinor() + "&currency=" + p.currency().toLowerCase(Locale.ROOT)
                + "&payment_method_types[]=card&confirm=false&capture_method=automatic"
                + "&metadata[paymentId]=" + p.paymentId() + "&metadata[orderId]=" + p.orderId();
        return parse(p, request("payment_intents", key, body));
    }

    @Override public Intent retrieve(Purchase p) {
        verifyAccount();
        return parse(p, request(path(p) + "?expand%5B%5D=latest_charge", null, null));
    }

    @Override public Intent cancel(Purchase p, String key) {
        verifyAccount();
        return parse(p, request(path(p) + "/cancel", key, ""));
    }

    private String path(Purchase p) {
        if (!p.externalId().matches("pi_[a-zA-Z0-9]+")) throw new Mismatch();
        return "payment_intents/" + p.externalId();
    }

    private boolean matches(Purchase p, JsonNode object) {
        return object.path("livemode").isBoolean() && !object.path("livemode").asBoolean()
                && object.path("amount").asLong(-1) == p.amountMinor()
                && p.currency().equalsIgnoreCase(object.path("currency").asString(""));
    }

    private Intent parse(Purchase p, JsonNode intent) {
        var metadata = intent.path("metadata");
        String id = intent.path("id").asString("");
        if (intent.hasNonNull("on_behalf_of") || intent.hasNonNull("transfer_data")
                || !matches(p, intent) || !id.matches("pi_[a-zA-Z0-9]+")
                || (p.externalId() != null && !id.equals(p.externalId()))
                || !p.paymentId().toString().equals(metadata.path("paymentId").asString(""))
                || !p.orderId().toString().equals(metadata.path("orderId").asString(""))) throw new Mismatch();

        Status status = switch (intent.path("status").asString("")) {
            case "requires_payment_method", "requires_confirmation", "requires_action" -> Status.READY;
            case "processing" -> Status.PROCESSING;
            case "canceled" -> Status.CANCELED;
            case "succeeded" -> {
                var charge = intent.path("latest_charge");
                yield matches(p, charge) && id.equals(charge.path("payment_intent").asString(""))
                        && "succeeded".equals(charge.path("status").asString(""))
                        && !charge.path("refunded").asBoolean(true)
                        && intent.path("amount_received").asLong(-1) == p.amountMinor()
                        && charge.path("amount_captured").asLong(-1) == p.amountMinor()
                        && charge.path("amount_refunded").asLong(-1) == 0
                        && charge.path("paid").asBoolean(false) && charge.path("captured").asBoolean(false)
                        && !charge.path("disputed").asBoolean(true)
                        ? Status.CAPTURED : Status.REVIEW;
            }
            default -> Status.REVIEW;
        };
        return new Intent(id, status, status == Status.READY ? intent.path("client_secret").asString(null) : null);
    }

    @Override public void close() { http.close(); }
}
