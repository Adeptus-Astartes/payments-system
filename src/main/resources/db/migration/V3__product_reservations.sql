-- NULL means the product has no fixed capacity. A checkout is for exactly one unit.
ALTER TABLE products ADD COLUMN available_units integer CHECK (available_units >= 0);

CREATE TABLE product_reservations (
    order_id uuid PRIMARY KEY REFERENCES orders(id),
    product_id text NOT NULL REFERENCES products(id),
    created_at timestamptz NOT NULL DEFAULT now()
);
