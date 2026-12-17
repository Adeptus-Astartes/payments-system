package com.squarebeam.payments.ratelimit;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.security.web.util.matcher.RequestMatcher;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.UUID;

import static org.springframework.security.web.servlet.util.matcher.PathPatternRequestMatcher.pathPattern;

public final class RateLimitFilter extends OncePerRequestFilter {
    private static final RequestMatcher PAYMENTS = pathPattern("/v1/payments/**");
    private final RateLimitClient client;

    public RateLimitFilter(RateLimitClient client) {
        this.client = client;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !PAYMENTS.matches(request);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String userId = UUID.fromString(request.getUserPrincipal().getName()).toString();
        switch (client.check(userId, request.getRemoteAddr())) {
            case RateLimitDecision.Denied denied -> {
                response.setHeader("Retry-After", Long.toString(denied.retryAfterSeconds()));
                response.setStatus(429);
            }
            case RateLimitDecision.Outcome.UNAVAILABLE -> response.setStatus(503);
            case RateLimitDecision.Outcome.ALLOWED -> chain.doFilter(request, response);
        }
    }
}
