CREATE TABLE orders (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL,
    checkout_id uuid NOT NULL,
    line_items jsonb NOT NULL CHECK (jsonb_typeof(line_items) = 'array' AND jsonb_array_length(line_items) > 0),
    total_minor bigint NOT NULL CHECK (total_minor > 0),
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    status text NOT NULL DEFAULT 'PAYABLE' CHECK (status IN ('PAYABLE', 'PENDING', 'PAID', 'CANCELED', 'EXPIRED', 'REVIEW')),
    UNIQUE (checkout_id),
    UNIQUE (id, total_minor, currency)
);

CREATE TABLE payments (
    id uuid PRIMARY KEY,
    order_id uuid NOT NULL UNIQUE,
    amount_minor bigint NOT NULL,
    currency text NOT NULL,
    provider text NOT NULL,
    account text NOT NULL,
    environment text NOT NULL CHECK (environment IN ('SANDBOX', 'PROD')),
    provider_payment_id text,
    state text NOT NULL DEFAULT 'CREATING' CHECK (state IN ('CREATING', 'PENDING', 'PAID', 'CANCELED', 'REVIEW')),
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (order_id, amount_minor, currency) REFERENCES orders (id, total_minor, currency),
    UNIQUE (provider, account, environment, provider_payment_id),
    UNIQUE (order_id, id),
    CHECK (state NOT IN ('PENDING', 'PAID') OR provider_payment_id IS NOT NULL)
);

CREATE TABLE api_requests (
    user_id uuid NOT NULL,
    operation text NOT NULL,
    key_digest bytea NOT NULL CHECK (octet_length(key_digest) = 32),
    request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
    payment_id uuid REFERENCES payments,
    http_status smallint CHECK (http_status BETWEEN 100 AND 599),
    response jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, operation, key_digest),
    CHECK (num_nonnulls(payment_id, http_status, response) IN (0, 3))
);

CREATE TABLE provider_operations (
    payment_id uuid NOT NULL REFERENCES payments,
    operation text NOT NULL CHECK (operation IN ('CREATE', 'CANCEL')),
    provider_key text NOT NULL UNIQUE,
    request_parameters jsonb NOT NULL CHECK (jsonb_typeof(request_parameters) = 'object'),
    first_attempt_at timestamptz,
    state text NOT NULL DEFAULT 'READY' CHECK (state IN ('READY', 'IN_PROGRESS', 'RETRY', 'SUCCEEDED', 'FAILED', 'REVIEW')),
    lease_until timestamptz,
    lease_token uuid,
    next_retry_at timestamptz NOT NULL DEFAULT now(),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    PRIMARY KEY (payment_id, operation),
    CHECK (num_nonnulls(lease_until, lease_token) = CASE WHEN state = 'IN_PROGRESS' THEN 2 ELSE 0 END)
);

CREATE INDEX provider_operations_due ON provider_operations (next_retry_at)
    WHERE state IN ('READY', 'RETRY');
CREATE INDEX provider_operations_leased ON provider_operations (lease_until)
    WHERE state = 'IN_PROGRESS';

CREATE TABLE payment_transitions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_id uuid NOT NULL REFERENCES payments,
    previous_state text,
    next_state text NOT NULL,
    reason text NOT NULL,
    correlation_id uuid NOT NULL,
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX payment_history ON payment_transitions (payment_id, occurred_at);

CREATE FUNCTION reject_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Immutable data in %', TG_TABLE_NAME USING ERRCODE = '23514';
END;
$$;

CREATE TRIGGER append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON payment_transitions
    FOR EACH STATEMENT EXECUTE FUNCTION reject_change();

CREATE TRIGGER frozen_order BEFORE UPDATE ON orders FOR EACH ROW
    WHEN ((OLD.id, OLD.user_id, OLD.checkout_id, OLD.line_items, OLD.total_minor, OLD.currency, OLD.expires_at)
       IS DISTINCT FROM
          (NEW.id, NEW.user_id, NEW.checkout_id, NEW.line_items, NEW.total_minor, NEW.currency, NEW.expires_at))
    EXECUTE FUNCTION reject_change();

CREATE TRIGGER frozen_operation BEFORE UPDATE ON provider_operations FOR EACH ROW
    WHEN ((OLD.payment_id, OLD.operation, OLD.provider_key, OLD.request_parameters)
       IS DISTINCT FROM (NEW.payment_id, NEW.operation, NEW.provider_key, NEW.request_parameters)
       OR (OLD.first_attempt_at IS NOT NULL AND OLD.first_attempt_at IS DISTINCT FROM NEW.first_attempt_at))
    EXECUTE FUNCTION reject_change();

CREATE TRIGGER frozen_payment BEFORE UPDATE ON payments FOR EACH ROW
    WHEN ((OLD.id, OLD.order_id, OLD.provider, OLD.account, OLD.environment)
       IS DISTINCT FROM (NEW.id, NEW.order_id, NEW.provider, NEW.account, NEW.environment)
       OR (OLD.provider_payment_id IS NOT NULL AND OLD.provider_payment_id IS DISTINCT FROM NEW.provider_payment_id)
       OR (OLD.state IN ('PAID', 'CANCELED') AND OLD.state <> NEW.state))
    EXECUTE FUNCTION reject_change();

-- A verified webhook may arrive before the provider object is bound locally.
CREATE TABLE webhook_inbox (
    provider text NOT NULL,
    account text NOT NULL,
    environment text NOT NULL CHECK (environment IN ('SANDBOX', 'PROD')),
    event_id text NOT NULL,
    object_id text NOT NULL,
    event_type text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    state text NOT NULL DEFAULT 'READY' CHECK (state IN ('READY', 'IN_PROGRESS', 'RETRY', 'PROCESSED', 'QUARANTINED')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_retry_at timestamptz NOT NULL DEFAULT now(),
    lease_token uuid,
    lease_until timestamptz,
    processed_at timestamptz,
    PRIMARY KEY (provider, account, environment, event_id),
    CHECK (num_nonnulls(lease_until, lease_token) = CASE WHEN state = 'IN_PROGRESS' THEN 2 ELSE 0 END),
    CHECK ((state = 'PROCESSED') = (processed_at IS NOT NULL))
);
CREATE INDEX webhook_due ON webhook_inbox (next_retry_at) WHERE state IN ('READY', 'RETRY');
CREATE INDEX webhook_leased ON webhook_inbox (lease_until) WHERE state = 'IN_PROGRESS';

-- The order is the aggregate and Kafka partition key.
CREATE TABLE outbox (
    event_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_id uuid NOT NULL REFERENCES orders,
    version bigint NOT NULL CHECK (version > 0),
    type text NOT NULL,
    schema_version integer NOT NULL CHECK (schema_version > 0),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    created_at timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    UNIQUE (aggregate_id, version, type)
);
CREATE UNIQUE INDEX one_capture_per_order ON outbox (aggregate_id) WHERE type = 'PaymentCaptured';
CREATE INDEX outbox_unpublished ON outbox (created_at, event_id) WHERE published_at IS NULL;

-- Deduplication must survive cleanup of published outbox rows.
CREATE TABLE consumer_inbox (
    consumer_name text NOT NULL,
    event_id uuid NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, event_id)
);

CREATE TABLE fulfillments (
    order_id uuid PRIMARY KEY,
    payment_id uuid NOT NULL UNIQUE,
    status text NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'FULFILLED', 'BLOCKED', 'REVIEW', 'CANCELED')),
    external_reference text,
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (order_id, payment_id) REFERENCES payments (order_id, id)
);

-- One grant per line. V1 freezes the order's JSON array, so positions are stable.
CREATE TABLE entitlements (
    order_id uuid NOT NULL REFERENCES fulfillments,
    line_number integer NOT NULL CHECK (line_number > 0),
    granted_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz,
    PRIMARY KEY (order_id, line_number)
);

CREATE FUNCTION check_entitlement_line() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM orders
        WHERE id = NEW.order_id AND NEW.line_number <= jsonb_array_length(line_items)
    ) THEN
        RAISE EXCEPTION 'Unknown order line' USING ERRCODE = '23503';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER valid_entitlement_line BEFORE INSERT OR UPDATE OF order_id, line_number ON entitlements
    FOR EACH ROW EXECUTE FUNCTION check_entitlement_line();
