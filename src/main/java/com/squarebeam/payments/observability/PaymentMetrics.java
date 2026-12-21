package com.squarebeam.payments.observability;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.Resource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Instant;
import java.util.Map;

import static java.nio.charset.StandardCharsets.UTF_8;

@Component
@Profile("observability")
@EnableScheduling
class PaymentMetrics {
    private final JdbcClient jdbc;
    private final MeterRegistry meters;
    private final String account;
    private final String query;
    private final ObjectProvider<KafkaListenerEndpointRegistry> listeners;
    private volatile Map<String, Object> snapshot = Map.of();
    private volatile long lastSuccess;

    PaymentMetrics(JdbcClient jdbc, MeterRegistry meters, ObjectProvider<KafkaListenerEndpointRegistry> listeners,
                   @Value("classpath:metrics.sql") Resource sql, @Value("${payments.sandbox.account}") String account,
                   @Value("${payments.stripe.enabled}") boolean stripe,
                   @Value("${payments.delivery.enabled}") boolean delivery) throws IOException {
        this.jdbc = jdbc;
        this.meters = meters;
        this.listeners = listeners;
        this.account = account;
        this.query = sql.getContentAsString(UTF_8);
        Gauge.builder("payments_snapshot_timestamp_seconds", this, m -> m.lastSuccess).register(meters);
        Gauge.builder("payments_stripe_enabled", () -> stripe ? 1 : 0).register(meters);
        Gauge.builder("payments_delivery_enabled", () -> delivery ? 1 : 0).register(meters);
        if (delivery) Gauge.builder("payments_kafka_lag_records", this, PaymentMetrics::lag).register(meters);
    }

    // One consistent read per interval. A slow or failed database never blocks the scrape endpoint.
    @Scheduled(fixedDelay = 15000)
    synchronized void refresh() {
        var row = jdbc.sql(query).param("account", account).query().singleRow();
        if (snapshot.isEmpty()) {
            // Column aliases are fixed in the packaged query. No database values become labels.
            for (String column : row.keySet()) {
                Gauge.builder("payments_" + column, this, m -> ((Number) m.snapshot.getOrDefault(column, Double.NaN)).doubleValue())
                        .register(meters);
            }
        }
        snapshot = Map.copyOf(row);
        lastSuccess = Instant.now().getEpochSecond();
    }

    private double lag() {
        var registry = listeners.getIfAvailable();
        if (registry == null) return Double.NaN;
        return registry.getListenerContainers().stream()
                .flatMap(container -> container.metrics().values().stream())
                .flatMap(metrics -> metrics.entrySet().stream())
                .filter(entry -> "records-lag-max".equals(entry.getKey().name()))
                .map(entry -> entry.getValue().metricValue())
                .filter(Number.class::isInstance)
                .mapToDouble(value -> ((Number) value).doubleValue())
                .filter(value -> Double.isFinite(value) && value >= 0)
                .max().orElse(Double.NaN);
    }
}
