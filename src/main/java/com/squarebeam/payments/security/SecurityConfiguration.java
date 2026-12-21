package com.squarebeam.payments.security;

import com.squarebeam.payments.ratelimit.RateLimitClient;
import com.squarebeam.payments.ratelimit.RateLimitFilter;
import com.squarebeam.payments.ratelimit.RateLimitProperties;
import jakarta.servlet.DispatcherType;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.authorization.AuthorizationDecision;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.intercept.AuthorizationFilter;

import java.net.InetAddress;
import java.util.UUID;

import static org.springframework.security.config.Customizer.withDefaults;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(RateLimitProperties.class)
public class SecurityConfiguration {
    @Bean
    SecurityFilterChain paymentSecurity(HttpSecurity http, RateLimitClient limiter) throws Exception {
        return http
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                // Checkout only accepts bearer headers. Revisit this if cookie authentication is added.
                .csrf(csrf -> csrf.ignoringRequestMatchers("/v1/payments", "/v1/orders", "/v1/checkouts", "/webhooks/stripe"))
                .authorizeHttpRequests(auth -> auth
                        .dispatcherTypeMatchers(DispatcherType.ERROR).permitAll()
                        .requestMatchers(HttpMethod.POST, "/webhooks/stripe").permitAll()
                        .requestMatchers(HttpMethod.GET, "/actuator/prometheus")
                        .access((authentication, context) -> new AuthorizationDecision(
                                InetAddress.ofLiteral(context.getRequest().getRemoteAddr()).isLoopbackAddress()))
                        .requestMatchers("/actuator/health", "/actuator/health/**").permitAll()
                        .requestMatchers("/v1/payments/**", "/v1/orders/**", "/v1/checkouts/**").authenticated()
                        .anyRequest().denyAll())
                .oauth2ResourceServer(resource -> resource.jwt(withDefaults()))
                .addFilterAfter(new RateLimitFilter(limiter), AuthorizationFilter.class)
                .build();
    }

    // Spring maps sub to Principal.getName(), which the payment controller uses as user_id.
    @Bean
    OAuth2TokenValidator<Jwt> paymentClaims() {
        return jwt -> {
            if (jwt.getExpiresAt() != null && isUserId(jwt.getSubject())) {
                return OAuth2TokenValidatorResult.success();
            }
            return OAuth2TokenValidatorResult.failure(new OAuth2Error("invalid_token"));
        };
    }

    private static boolean isUserId(String subject) {
        if (subject == null) {
            return false;
        }
        try {
            return UUID.fromString(subject).toString().equalsIgnoreCase(subject);
        } catch (IllegalArgumentException ex) {
            return false;
        }
    }
}
