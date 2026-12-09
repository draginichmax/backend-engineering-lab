CREATE TABLE inbox (
    event_id UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE order_documents (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES platform_orders (id),
    source_event_id UUID NOT NULL UNIQUE,
    amount NUMERIC(10, 2) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
