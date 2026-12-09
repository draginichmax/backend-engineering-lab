CREATE TABLE outbox (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES platform_orders (id),
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ,
    CONSTRAINT order_id_event_type_unique UNIQUE (order_id, event_type)
);

