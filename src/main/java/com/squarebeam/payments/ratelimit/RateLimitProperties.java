package com.squarebeam.payments.ratelimit;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.net.URI;
import java.time.Duration;

@ConfigurationProperties("payments.rate-limit")
public record RateLimitProperties(URI url, Duration timeout) {
    public RateLimitProperties {
        if (url == null || url.getHost() == null || !("http".equals(url.getScheme()) || "https".equals(url.getScheme()))) {
            throw new IllegalArgumentException("Expected an HTTP(S) rate limiter URL");
        }
        if (timeout == null || !timeout.isPositive()) {
            throw new IllegalArgumentException("Rate limiter timeout must be positive");
        }
    }
}
