package com.squarebeam.payments.provider;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Repository
public class ProviderOperationRepository {
    private final JdbcClient jdbc;

    public ProviderOperationRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueueCreate(UUID paymentId) {
        var operation = ProviderOperation.CREATE;
        int inserted = jdbc.sql("""
                INSERT INTO provider_operations (payment_id, operation, provider_key, request_parameters)
                SELECT id, ?, ?, jsonb_build_object(
                    'paymentId', id, 'orderId', order_id, 'amountMinor', amount_minor, 'currency', currency,
                    'provider', provider, 'account', account, 'environment', environment)
                FROM payments WHERE id = ?
                """).params(operation.name(), operation.keyFor(paymentId), paymentId).update();
        if (inserted != 1) {
            throw new IllegalStateException("Cannot queue creation for a missing payment");
        }
    }
}
