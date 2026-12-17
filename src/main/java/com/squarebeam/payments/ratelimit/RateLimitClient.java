package com.squarebeam.payments.ratelimit;

import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;

import static com.squarebeam.payments.ratelimit.RateLimitDecision.Outcome.ALLOWED;
import static com.squarebeam.payments.ratelimit.RateLimitDecision.Outcome.UNAVAILABLE;

@Component
public class RateLimitClient implements AutoCloseable {
    private final HttpClient http;
    private final URI endpoint;
    private final Duration timeout;
    private final JsonMapper json;

    public RateLimitClient(RateLimitProperties properties, JsonMapper json) {
        this.json = json;
        endpoint = properties.url().resolve("/ratelimiter.v1.RateLimitService/Check");
        timeout = properties.timeout();
        http = HttpClient.newBuilder().connectTimeout(timeout).version(HttpClient.Version.HTTP_1_1).build();
    }

    RateLimitDecision check(String userId, String address) {
        // Check matches a single rule. Stop charging other buckets on the first rejection.
        var user = check("user_id", userId, "per-user");
        if (user != ALLOWED) {
            return user;
        }
        var ip = check("remote_address", address, "per-ip");
        if (ip != ALLOWED) {
            return ip;
        }
        // The global rule is keyed by tenant. Use one shared bucket across replicas.
        return check("tenant", "global", "global");
    }

    private RateLimitDecision check(String descriptor, String value, String expectedRule) {
        var entries = Map.of(descriptor, value);
        var request = HttpRequest.newBuilder(endpoint).timeout(timeout)
                .header("Content-Type", "application/json")
                .header("Connect-Protocol-Version", "1")
                .POST(HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(Map.of("entries", entries))))
                .build();
        try {
            var response = http.send(request, HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() != 200) {
                return UNAVAILABLE;
            }
            var body = json.readTree(response.body());
            // Unmatched descriptors return allowed=true without a rule. Require the intended rule.
            if (body == null || !expectedRule.equals(body.path("rule").asString(""))) {
                return UNAVAILABLE;
            }
            var allowed = body.path("allowed");
            if (allowed.isBoolean() && allowed.booleanValue()) {
                return ALLOWED;
            }
            // Connect's protobuf JSON may omit the default false value.
            if (!allowed.isMissingNode() && !allowed.isBoolean()) {
                return UNAVAILABLE;
            }
            long seconds = response.headers().firstValueAsLong("Retry-After").orElse(0);
            return seconds > 0 ? new RateLimitDecision.Denied(seconds) : UNAVAILABLE;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return UNAVAILABLE;
        } catch (IOException | JacksonException | NumberFormatException ex) {
            return UNAVAILABLE;
        }
    }

    @Override
    public void close() {
        http.close();
    }
}
