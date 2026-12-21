package com.squarebeam.payments.provider;

import com.squarebeam.payments.payment.PaymentState;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.UUID;

class StripeChargeAudit {
    private static final Logger log = LoggerFactory.getLogger(StripeChargeAudit.class);
    private final Counter unmatched;
    private final JdbcClient jdbc;
    private final StripeSandbox stripe;
    private final String account;

    StripeChargeAudit(JdbcClient jdbc, StripeSandbox stripe, String account, MeterRegistry meters) {
        unmatched = meters.counter("payments_stripe_unmatched_captures");
        this.jdbc = jdbc;
        this.stripe = stripe;
        this.account = account;
    }

    // One page per tick. The reverse scan catches Stripe captures without a corresponding paid order.
    @Scheduled(fixedDelay = 30000)
    public void scan() {
        UUID token = UUID.randomUUID();
        var cursor = jdbc.sql("""
                INSERT INTO stripe_charge_audit(account, next_page_at, token)
                VALUES (?, now() + interval '5 minutes', ?)
                ON CONFLICT (account) DO UPDATE SET next_page_at = excluded.next_page_at, token = excluded.token
                WHERE stripe_charge_audit.next_page_at <= now()
                RETURNING coalesce(after_charge, '')
                """).params(account, token).query(String.class).optional();
        if (cursor.isEmpty()) return;
        var page = stripe.charges(cursor.get().isEmpty() ? null : cursor.get());
        if (!page.path("data").isArray() || !page.path("has_more").isBoolean()) throw new PaymentProvider.Mismatch();
        String last = null;
        for (var charge : page.path("data")) {
            last = charge.path("id").asString("");
            if (!last.matches("ch_[a-zA-Z0-9]+") || charge.path("livemode").asBoolean(true)) {
                throw new PaymentProvider.Mismatch();
            }
            if (!charge.path("captured").asBoolean(false)) continue;
            String intent = charge.path("payment_intent").asString("");
            boolean matched = jdbc.sql("""
                    SELECT EXISTS (SELECT 1 FROM payments WHERE provider = 'stripe' AND environment = 'SANDBOX'
                      AND account = ? AND provider_payment_id = ? AND state = ?
                      AND amount_minor = ? AND currency = upper(?))
                    """).params(account, intent, PaymentState.PAID.name(), charge.path("amount_captured").asLong(-1),
                    charge.path("currency").asString("")).query(Boolean.class).single();
            if (!matched) {
                unmatched.increment();
                log.error("Unmatched Stripe capture {} for account {}", last, account);
            }
        }
        boolean more = page.path("has_more").asBoolean();
        if (more && (last == null || last.equals(cursor.get()))) throw new PaymentProvider.Mismatch();
        jdbc.sql("""
                UPDATE stripe_charge_audit SET after_charge = ?, token = NULL,
                    next_page_at = CASE WHEN ? THEN now() ELSE now() + interval '1 day' END
                WHERE account = ? AND token = ?
                """).params(more ? last : null, more, account, token).update();
    }
}
