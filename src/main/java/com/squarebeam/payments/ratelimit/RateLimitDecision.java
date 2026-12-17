package com.squarebeam.payments.ratelimit;

sealed interface RateLimitDecision {
    enum Outcome implements RateLimitDecision { ALLOWED, UNAVAILABLE }
    record Denied(long retryAfterSeconds) implements RateLimitDecision {}
}
