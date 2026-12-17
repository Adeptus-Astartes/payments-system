CREATE TABLE products (
    id text PRIMARY KEY,
    description text NOT NULL CHECK (length(description) > 0),
    unit_minor bigint NOT NULL CHECK (unit_minor > 0),
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$')
);

INSERT INTO products (id, description, unit_minor, currency)
VALUES ('studio-hour', 'Studio session, 1 hour', 4900, 'USD');

-- A checkout fixes one product and its price for a single buyer.
CREATE TABLE checkout_quotes (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL,
    product_id text NOT NULL REFERENCES products(id),
    description text NOT NULL,
    total_minor bigint NOT NULL CHECK (total_minor > 0),
    currency text NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    expires_at timestamptz NOT NULL
);

CREATE TRIGGER frozen_quote BEFORE UPDATE ON checkout_quotes
    FOR EACH ROW EXECUTE FUNCTION reject_change();
