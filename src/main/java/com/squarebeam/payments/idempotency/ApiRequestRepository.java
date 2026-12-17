package com.squarebeam.payments.idempotency;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;

@Repository
@Transactional(propagation = Propagation.MANDATORY)
public class ApiRequestRepository {
    public record Replay(UUID paymentId, String statusUrl) {}
    public static class KeyReused extends RuntimeException {}

    private final JdbcClient jdbc;

    public ApiRequestRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** An empty result means the caller owns the claim and must complete it before commit. */
    public Optional<Replay> claimOrReplay(ApiRequest claim) {
        int inserted = jdbc.sql("""
                INSERT INTO api_requests (user_id, operation, key_digest, request_hash)
                VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING
                """).params(claim.userId(), claim.operation(), claim.keyDigest(), claim.requestHash()).update();
        if (inserted == 1) {
            return Optional.empty();
        }

        // READ COMMITTED gives this statement a fresh snapshot after a concurrent insert commits.
        return Optional.of(jdbc.sql("""
                SELECT request_hash, http_status, response->>'paymentId' AS id, response->>'statusUrl' AS url
                FROM api_requests WHERE user_id = ? AND operation = ? AND key_digest = ?
                """).params(claim.userId(), claim.operation(), claim.keyDigest()).query((rs, row) -> {
            if (!Arrays.equals(claim.requestHash(), rs.getBytes("request_hash"))) {
                throw new KeyReused();
            }
            if (rs.getInt("http_status") != 202) {
                throw new IllegalStateException("Incomplete payment claim");
            }
            return new Replay(UUID.fromString(rs.getString("id")), rs.getString("url"));
        }).single());
    }

    public void complete(ApiRequest claim, UUID paymentId, String statusUrl) {
        int updated = jdbc.sql("""
                UPDATE api_requests SET payment_id = ?, http_status = 202,
                    response = jsonb_build_object('paymentId', ?::uuid, 'statusUrl', ?::text)
                WHERE user_id = ? AND operation = ? AND key_digest = ? AND payment_id IS NULL
                """).params(paymentId, paymentId, statusUrl,
                claim.userId(), claim.operation(), claim.keyDigest()).update();
        if (updated != 1) {
            throw new IllegalStateException("Missing payment claim");
        }
    }
}
