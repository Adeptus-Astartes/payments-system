package com.squarebeam.payments.payment;

import com.squarebeam.payments.idempotency.ApiRequestRepository;
import com.squarebeam.payments.order.OrderRepository;
import com.squarebeam.payments.provider.ProviderOperationRepository;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class PaymentServiceTest {
    private static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");
    private static final AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
    private static JdbcClient jdbc;
    private static PaymentService service;

    @EnableTransactionManagement
    static class Transactions {}

    @BeforeAll
    static void start() {
        postgres.start();
        var ds = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        Flyway.configure().dataSource(ds).load().migrate();
        jdbc = JdbcClient.create(ds);
        context.registerBean(JdbcClient.class, () -> jdbc);
        context.registerBean(DataSourceTransactionManager.class, () -> new DataSourceTransactionManager(ds));
        context.registerBean(PaymentService.Checkout.class, () -> order ->
                new PaymentService.Provider("stripe", "merchant", Payment.Environment.SANDBOX));
        context.register(Transactions.class, OrderRepository.class, PaymentRepository.class,
                ApiRequestRepository.class, ProviderOperationRepository.class, PaymentService.class);
        context.refresh();
        service = context.getBean(PaymentService.class);
    }

    @AfterAll
    static void stop() {
        context.close();
        postgres.stop();
    }

    private UUID order(UUID user) {
        UUID id = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO orders (id, user_id, checkout_id, line_items, total_minor, currency, expires_at)
                VALUES (?, ?, gen_random_uuid(), '[{"quantity":1}]', 1200, 'USD', now() + interval '1 hour')
                """).params(id, user).update();
        return id;
    }

    @Test
    void concurrentRequestsShareOnePaymentAndReplayAfterClosure() throws Exception {
        UUID user = UUID.randomUUID();
        UUID order = order(user);
        UUID key = UUID.randomUUID();
        var start = new CyclicBarrier(8);
        var results = new ArrayList<Future<PaymentService.Accepted>>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < start.getParties(); i++) {
                UUID attempt = i < 4 ? key : UUID.randomUUID();
                results.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return service.submit(user, order, attempt);
                }));
            }
            var accepted = results.getFirst().get(15, TimeUnit.SECONDS);
            for (var result : results) {
                assertEquals(accepted, result.get(15, TimeUnit.SECONDS));
            }
            UUID id = accepted.paymentId();
            assertEquals(PaymentState.CREATING, service.status(user, id).status());
            assertThrows(PaymentService.NotFound.class, () -> service.status(UUID.randomUUID(), id));
            assertEquals(1, jdbc.sql("SELECT count(*) FROM provider_operations WHERE payment_id = ? AND operation = 'CREATE'")
                    .param(id).query(Integer.class).single());
            assertEquals(1, jdbc.sql("SELECT count(*) FROM payment_transitions WHERE payment_id = ?")
                    .param(id).query(Integer.class).single());
            jdbc.sql("UPDATE orders SET status = 'CANCELED' WHERE id = ?").param(order).update();
            assertEquals(accepted, service.submit(user, order, key));
            assertThrows(PaymentService.Conflict.class, () -> service.submit(user, order, UUID.randomUUID()));
            assertThrows(PaymentService.Conflict.class, () -> service.submit(user, order(user), key));
            assertEquals(5, jdbc.sql("SELECT count(*) FROM api_requests WHERE user_id = ?")
                    .param(user).query(Integer.class).single());
        }
    }

    @Test
    void providerOperationRollsBackWithCheckoutAndRetryUsesFrozenPaymentData() {
        UUID user = UUID.randomUUID();
        UUID order = order(user);
        UUID key = UUID.randomUUID();
        var tx = new TransactionTemplate(context.getBean(DataSourceTransactionManager.class));
        UUID rolledBack = tx.execute(status -> {
            var accepted = service.submit(user, order, key);
            status.setRollbackOnly();
            return accepted.paymentId();
        });
        assertEquals(0, jdbc.sql("SELECT count(*) FROM provider_operations WHERE payment_id = ?")
                .param(rolledBack).query(Integer.class).single());

        UUID id = service.submit(user, order, key).paymentId();
        assertNotEquals(rolledBack, id);
        assertEquals("create:" + id, jdbc.sql("""
                SELECT provider_key FROM provider_operations
                WHERE payment_id = ? AND operation = 'CREATE' AND state = 'READY' AND attempts = 0
                  AND request_parameters = jsonb_build_object(
                    'paymentId', ?::uuid, 'orderId', ?::uuid, 'amountMinor', 1200, 'currency', 'USD',
                    'provider', 'stripe', 'account', 'merchant', 'environment', 'SANDBOX')
                """).params(id, id, order).query(String.class).single());
    }

    @Test
    void sameKeyIsIndependentAcrossUsers() {
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        UUID firstOrder = order(first);
        UUID secondOrder = order(second);
        UUID key = UUID.randomUUID();

        var a = service.submit(first, firstOrder, key);
        var b = service.submit(second, secondOrder, key);
        assertNotEquals(a.paymentId(), b.paymentId());
        assertEquals(a, service.submit(first, firstOrder, key));
        assertEquals(b, service.submit(second, secondOrder, key));
    }

    @Test
    void foreignAndExpiredOrdersLeaveNoClaim() {
        UUID user = UUID.randomUUID();
        UUID order = order(user);
        UUID key = UUID.randomUUID();
        assertThrows(PaymentService.NotFound.class, () -> service.submit(UUID.randomUUID(), order, key));
        jdbc.sql("UPDATE orders SET status = 'EXPIRED' WHERE id = ?").param(order).update();
        assertThrows(PaymentService.Conflict.class, () -> service.submit(user, order, key));
        assertEquals(0, jdbc.sql("SELECT count(*) FROM api_requests WHERE user_id = ?")
                .param(user).query(Integer.class).single());
    }
}
