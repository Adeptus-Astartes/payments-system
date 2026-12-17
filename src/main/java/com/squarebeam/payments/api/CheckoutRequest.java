package com.squarebeam.payments.api;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.core.JacksonException;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.security.Principal;
import java.util.UUID;

public final class CheckoutRequest {
    private CheckoutRequest() {}

    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    public static UUID authenticatedUser(Principal principal) {
        if (principal == null) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
        }
        return uuid(principal.getName(), HttpStatus.UNAUTHORIZED);
    }

    public static String singleField(byte[] body, String field) {
        try {
            var json = JSON.readTree(body);
            if (json != null && json.isObject() && json.size() == 1 && json.path(field).isString()) {
                return json.get(field).stringValue();
            }
        } catch (JacksonException ignored) {
            // Keep parser details and request contents out of the response.
        }
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
    }

    public static UUID uuid(String value, HttpStatus error) {
        try {
            UUID id = UUID.fromString(value);
            if (id.toString().equalsIgnoreCase(value)) {
                return id;
            }
        } catch (IllegalArgumentException ignored) {
            // Reject noncanonical UUIDs as well as parse failures.
        }
        throw new ResponseStatusException(error);
    }
}
