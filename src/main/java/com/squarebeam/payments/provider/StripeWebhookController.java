package com.squarebeam.payments.provider;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import com.stripe.exception.SignatureVerificationException;
import com.stripe.net.Webhook;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

import static java.nio.charset.StandardCharsets.UTF_8;

@RestController
@ConditionalOnProperty(name = "payments.stripe.enabled", havingValue = "true")
class StripeWebhookController {
    private static final int LIMIT = 256 * 1024;
    private static final Pattern TIMESTAMP = Pattern.compile("(?:^|,)t=(\\d{1,12})(?=,|$)");
    private static final Set<String> TYPES = Set.of("payment_intent.succeeded", "payment_intent.canceled",
            "payment_intent.payment_failed", "payment_intent.processing", "payment_intent.requires_action");
    private final Counter invalidSignatures;
    private final JdbcClient jdbc;
    private final String account;
    private final List<String> secrets;
    private final JsonMapper json = JsonMapper.builder().build();

    StripeWebhookController(JdbcClient jdbc, MeterRegistry meters, @Value("${payments.sandbox.account}") String account,
                            @Value("${payments.stripe.webhook-secrets}") String secrets) {
        invalidSignatures = meters.counter("payments_webhook_signature_failures");
        this.jdbc = jdbc;
        this.account = account;
        this.secrets = secrets.isBlank() ? List.of() : List.of(secrets.split(",", -1));
        if (this.secrets.stream().anyMatch(key -> !key.matches("whsec_[a-zA-Z0-9]+"))) {
            throw new IllegalArgumentException("Expected comma-separated Stripe endpoint signing secrets");
        }
    }

    @PostMapping(value = "/webhooks/stripe", consumes = "application/json")
    ResponseEntity<Void> receive(HttpServletRequest request) throws IOException {
        if (secrets.isEmpty()) return ResponseEntity.status(503).build();
        if (!request.isSecure() && !InetAddress.getByName(request.getRemoteAddr()).isLoopbackAddress()) {
            return ResponseEntity.status(403).build();
        }
        if (request.getContentLengthLong() > LIMIT) return ResponseEntity.status(413).build();
        byte[] raw = request.getInputStream().readNBytes(LIMIT + 1);
        if (raw.length > LIMIT) return ResponseEntity.status(413).build();
        try {
            String body = UTF_8.newDecoder().decode(ByteBuffer.wrap(raw)).toString();
            if (!verified(body, request.getHeader("Stripe-Signature"))) {
                invalidSignatures.increment();
                org.slf4j.LoggerFactory.getLogger(StripeWebhookController.class)
                        .warn("Rejected Stripe webhook signature for account {}", account);
                return ResponseEntity.badRequest().build();
            }
            var event = json.readTree(body);
            if (!event.path("object").asString("").equals("event") || !event.path("livemode").isBoolean()
                    || event.path("livemode").asBoolean() || event.hasNonNull("context")
                    || (event.hasNonNull("account") && !account.equals(event.path("account").asString("")))) {
                return ResponseEntity.badRequest().build();
            }
            String type = event.path("type").asString("");
            if (!TYPES.contains(type)) return ResponseEntity.noContent().build();
            String id = event.path("id").asString("");
            var object = event.path("data").path("object");
            String intent = object.path("id").asString("");
            if (!id.matches("evt_[a-zA-Z0-9]{1,255}") || !intent.matches("pi_[a-zA-Z0-9]{1,255}")
                    || !"payment_intent".equals(object.path("object").asString(""))) {
                return ResponseEntity.badRequest().build();
            }
            // One autocommitted statement. Let database errors propagate so Stripe retries.
            jdbc.sql("""
                    INSERT INTO webhook_inbox(provider, account, environment, event_id, object_id, event_type)
                    VALUES ('stripe', ?, 'SANDBOX', ?, ?, ?) ON CONFLICT DO NOTHING
                    """).params(account, id, intent, type).update();
            return ResponseEntity.noContent().build();
        } catch (CharacterCodingException | JacksonException malformed) {
            return ResponseEntity.badRequest().build();
        }
    }

    private boolean verified(String body, String header) {
        if (header == null) return false;
        var timestamp = TIMESTAMP.matcher(header);
        if (!timestamp.find() || Math.abs(Instant.now().getEpochSecond() - Long.parseLong(timestamp.group(1))) > 300
                || timestamp.find()) return false;
        for (String secret : secrets) {
            try {
                if (Webhook.Signature.verifyHeader(body, header, secret, 300)) return true;
            } catch (SignatureVerificationException invalid) {
                // Both endpoint secrets can be active during rotation.
            } catch (IllegalArgumentException | IndexOutOfBoundsException malformed) {
                return false;
            }
        }
        return false;
    }
}
