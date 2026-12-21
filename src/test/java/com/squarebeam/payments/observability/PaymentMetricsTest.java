package com.squarebeam.payments.observability;

import com.squarebeam.payments.PaymentsApplication;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import static org.junit.jupiter.api.Assertions.*;

class PaymentMetricsTest {
    @Test void exposesOnlyAggregatesOnSeparateManagementPort() throws Exception {
        try (var postgres = new PostgreSQLContainer("postgres:17-alpine"); var client = HttpClient.newHttpClient()) {
            postgres.start();
            try (var app = new SpringApplicationBuilder(PaymentsApplication.class).profiles("observability").run(
                    "--server.address=127.0.0.1", "--server.port=0", "--management.server.port=0",
                    "--payments.stripe.enabled=false", "--payments.delivery.enabled=false",
                    "--payments.sandbox.account=acct_test", "--PAYMENTS_JWT_ISSUER_URI=http://127.0.0.1",
                    "--PAYMENTS_JWT_AUDIENCE=payments", "--PAYMENTS_DB_URL=" + postgres.getJdbcUrl(),
                    "--PAYMENTS_DB_USER=" + postgres.getUsername(), "--PAYMENTS_DB_PASSWORD=" + postgres.getPassword())) {
                var jdbc = app.getBean(JdbcClient.class);
                jdbc.sql("""
                        INSERT INTO webhook_inbox(provider, account, environment, event_id, object_id, event_type, state)
                        SELECT 'stripe', account, 'SANDBOX', 'evt_private', 'pi_private',
                               'payment_intent.payment_failed', 'QUARANTINED'
                        FROM (VALUES ('acct_test'), ('acct_other')) AS accounts(account)
                        """).update();
                var metrics = app.getBean(PaymentMetrics.class);
                metrics.refresh();
                var env = app.getEnvironment();
                assertEquals(404, scrape(client, env.getRequiredProperty("local.server.port")).statusCode());
                String port = env.getRequiredProperty("local.management.port");
                var response = scrape(client, port);
                assertEquals(200, response.statusCode());
                String body = response.body();
                assertTrue(body.contains("payments_webhook_quarantined 1"));
                assertTrue(body.contains("payments_failed_attempts_15m 1"));
                assertTrue(body.contains("payments_delivery_enabled 0"));
                assertFalse(body.contains("acct_test") || body.contains("evt_private") || body.contains("pi_private"));
                jdbc.sql("UPDATE webhook_inbox SET state='PROCESSED', processed_at=now() WHERE account='acct_test'").update();
                metrics.refresh();
                assertTrue(scrape(client, port).body().contains("payments_webhook_quarantined 0"));
            }
        }
    }

    private HttpResponse<String> scrape(HttpClient client, String port) throws Exception {
        var url = URI.create("http://127.0.0.1:" + port + "/actuator/prometheus");
        return client.send(HttpRequest.newBuilder(url).GET().build(), HttpResponse.BodyHandlers.ofString());
    }
}
