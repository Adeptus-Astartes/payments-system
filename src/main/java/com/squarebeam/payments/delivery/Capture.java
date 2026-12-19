package com.squarebeam.payments.delivery;

import com.squarebeam.payments.provider.PaymentProvider.Purchase;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.util.UUID;

record Capture(UUID eventId, UUID orderId, UUID paymentId, long amountMinor, String currency,
               long version, int schemaVersion, String type) {
    static final String TOPIC = "payments.events.v1";
    static final String GROUP = "fulfillment.v1";
    static final String TYPE = "PaymentCaptured";
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    String encode() {
        return JSON.writeValueAsString(this);
    }

    static Capture decode(String key, String body) {
        try {
            if (body == null || body.length() > 2048) throw new Invalid();
            var event = JSON.readValue(body, Capture.class);
            if (event == null || event.eventId == null || event.orderId == null || event.paymentId == null
                    || !event.orderId.toString().equals(key) || !TYPE.equals(event.type)
                    || event.version != 1 || event.schemaVersion != 1 || !JSON.readTree(event.encode()).equals(JSON.readTree(body))) throw new Invalid();
            return event;
        } catch (tools.jackson.core.JacksonException e) {
            throw new Invalid();
        }
    }

    Purchase purchase(String externalId) {
        return new Purchase(paymentId, orderId, amountMinor, currency, externalId);
    }

    static final class Invalid extends RuntimeException {}
}
