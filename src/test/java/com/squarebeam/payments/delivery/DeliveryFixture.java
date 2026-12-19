package com.squarebeam.payments.delivery;

import com.squarebeam.payments.provider.PaymentProvider;
import org.springframework.jdbc.core.simple.JdbcClient;

import java.util.UUID;
import java.util.function.Function;

final class DeliveryFixture {
    static PaymentProvider provider(Function<UUID, PaymentProvider.Status> outcomes) {
        return new PaymentProvider() {
            public Intent create(Purchase purchase, String key) { throw new AssertionError(); }
            public Intent cancel(Purchase purchase, String key) { throw new AssertionError(); }
            public Intent retrieve(Purchase purchase) {
                var status = outcomes.apply(purchase.paymentId());
                if (status == null) throw new Retry();
                return new Intent(purchase.externalId(), status, null);
            }
        };
    }

    static void seed(JdbcClient jdbc, Capture capture, boolean due) {
        UUID order = capture.orderId();
        UUID payment = capture.paymentId();
        UUID event = capture.eventId();
        jdbc.sql("""
                INSERT INTO orders(id,user_id,checkout_id,line_items,total_minor,currency,expires_at,status)
                VALUES (?,gen_random_uuid(),gen_random_uuid(),'[{},{}]',?,?,now()+interval '1 hour','PAID')
                """).params(order, capture.amountMinor(), capture.currency()).update();
        jdbc.sql("""
                INSERT INTO payments(id,order_id,amount_minor,currency,provider,account,environment,provider_payment_id,state)
                VALUES (?,?,?,?,'stripe','acct_test','SANDBOX',?,'PAID')
                """).params(payment, order, capture.amountMinor(), capture.currency(), "pi_" + payment).update();
        jdbc.sql("""
                INSERT INTO outbox(event_id,aggregate_id,version,type,schema_version,payload,next_attempt_at)
                VALUES (?,?,?,?,?,jsonb_build_object('orderId',?,'paymentId',?,'amountMinor',?,'currency',?),
                    CASE WHEN ? THEN now() ELSE now()+interval '1 hour' END)
                """).params(event, order, capture.version(), capture.type(), capture.schemaVersion(),
                order, payment, capture.amountMinor(), capture.currency(), due).update();
    }
}
