package com.squarebeam.payments.ratelimit;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.security.web.util.matcher.OrRequestMatcher;
import org.springframework.security.web.util.matcher.RequestMatcher;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.net.InetAddress;
import java.util.UUID;

import static org.springframework.security.web.servlet.util.matcher.PathPatternRequestMatcher.pathPattern;

public final class RateLimitFilter extends OncePerRequestFilter {
    private static final RequestMatcher CHECKOUT = new OrRequestMatcher(
            pathPattern("/v1/payments/**"), pathPattern("/v1/orders/**"), pathPattern("/v1/checkouts/**"));
    private final RateLimitClient client;

    public RateLimitFilter(RateLimitClient client) {
        this.client = client;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return !CHECKOUT.matches(request);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        var authentication = (JwtAuthenticationToken) request.getUserPrincipal();
        // Only the issuer can attest a proxy address. Ignore HTTP forwarding headers.
        String address = request.getRemoteAddr();
        Object claim = authentication.getToken().getClaims().get("client_ip");
        if (claim != null) {
            try {
                address = InetAddress.ofLiteral(claim.toString()).getHostAddress();
            } catch (IllegalArgumentException invalid) {
                response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
                return;
            }
        }
        String userId = UUID.fromString(authentication.getName()).toString();
        switch (client.check(userId, address)) {
            case RateLimitDecision.Denied denied -> {
                response.setHeader("Retry-After", Long.toString(denied.retryAfterSeconds()));
                response.setStatus(429);
            }
            case RateLimitDecision.Outcome.UNAVAILABLE -> response.setStatus(503);
            case RateLimitDecision.Outcome.ALLOWED -> chain.doFilter(request, response);
        }
    }
}
