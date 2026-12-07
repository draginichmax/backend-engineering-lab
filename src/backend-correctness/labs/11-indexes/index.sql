CREATE TABLE lab_index_orders (
  id integer PRIMARY KEY,
  customer_id integer NOT NULL,
  amount integer NOT NULL,
  note text NOT NULL
);

INSERT INTO lab_index_orders (id, customer_id, amount, note)
SELECT
  n,
  (n % 10000) + 1,
  (n % 5000) + 100,
  repeat('x', 100)
FROM generate_series(1, 300000) AS n;

ANALYZE lab_index_orders;

CREATE INDEX lab_index_orders_customer_id ON lab_index_orders (customer_id);