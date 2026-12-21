package com.squarebeam.payments.provider;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.transaction.support.TransactionTemplate;

import java.net.URI;

@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "payments.stripe.enabled", havingValue = "true")
class StripeConfiguration {
    @Bean
    StripeSandbox stripeSandbox(@Value("${payments.stripe.secret}") String secret,
                                @Value("${payments.sandbox.account}") String account) {
        return new StripeSandbox(secret, account, URI.create("https://api.stripe.com"));
    }

    @Bean
    @ConditionalOnProperty(name = "payments.delivery.enabled", havingValue = "true")
    StripeChargeAudit stripeChargeAudit(JdbcClient jdbc, StripeSandbox stripe, MeterRegistry meters,
                                        @Value("${payments.sandbox.account}") String account) {
        return new StripeChargeAudit(jdbc, stripe, account, meters);
    }

    @Bean
    ProviderWorker providerWorker(JdbcClient jdbc, TransactionTemplate tx, PaymentProvider stripe,
                                  @Value("${payments.sandbox.account}") String account) {
        return new ProviderWorker(jdbc, tx, stripe, account);
    }
}
