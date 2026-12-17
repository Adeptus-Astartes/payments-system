package com.squarebeam.payments.idempotency;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.UUID;

import static java.nio.charset.StandardCharsets.UTF_8;

public final class ApiRequest {
    private final UUID userId;
    private final String operation;
    private final byte[] keyDigest;
    private final byte[] requestHash;

    private ApiRequest(UUID userId, String operation, UUID key, UUID orderId) {
        this.userId = userId;
        this.operation = operation;
        this.keyDigest = digest(key.toString());
        this.requestHash = digest(operation + " " + orderId);
    }

    public static ApiRequest payment(UUID userId, UUID key, UUID orderId) {
        return new ApiRequest(userId, "POST /v1/payments", key, orderId);
    }

    UUID userId() {
        return userId;
    }

    String operation() {
        return operation;
    }

    byte[] keyDigest() {
        return keyDigest.clone();
    }

    byte[] requestHash() {
        return requestHash.clone();
    }

    private static byte[] digest(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
