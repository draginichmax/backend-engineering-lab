CREATE TYPE order_status AS ENUM('pending', 'confirmed', 'cancelled');

CREATE TABLE platform_orders (
    id UUID PRIMARY KEY,
    idempotency_key UUID UNIQUE NOT NULL,
    amount NUMERIC(10, 2) NOT NULL,
    status order_status DEFAULT 'pending' NOT NULL,
    version INT DEFAULT 1 NOT NULL,
    CONSTRAINT platform_orders_amount_positive CHECK (amount > 0)
);
