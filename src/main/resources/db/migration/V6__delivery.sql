ALTER TABLE outbox
    ADD COLUMN attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    ADD COLUMN next_attempt_at timestamptz NOT NULL DEFAULT now(),
    ADD COLUMN lease_token uuid,
    ADD COLUMN lease_until timestamptz,
    ADD COLUMN failed_at timestamptz,
    ADD CHECK ((lease_token IS NULL) = (lease_until IS NULL)),
    ADD CHECK (num_nonnulls(published_at, failed_at, lease_token) <= 1);

CREATE INDEX outbox_due ON outbox(next_attempt_at) WHERE published_at IS NULL AND failed_at IS NULL;

-- Keep broker coordinates and a validated reference, never arbitrary record bodies.
CREATE TABLE delivery_failures (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    record_offset bigint NOT NULL,
    event_id uuid,
    reason text NOT NULL,
    failed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, partition_id, record_offset)
);

ALTER TABLE fulfillments ADD COLUMN check_after timestamptz NOT NULL DEFAULT now() + interval '1 day';
CREATE INDEX fulfillment_due ON fulfillments(check_after) WHERE status = 'FULFILLED';

-- Resume a sandbox charge audit after downtime or replica replacement.
CREATE TABLE stripe_charge_audit (
    account text PRIMARY KEY,
    after_charge text,
    next_page_at timestamptz NOT NULL DEFAULT now(),
    token uuid
);
