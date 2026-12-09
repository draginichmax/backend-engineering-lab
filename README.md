# Backend Engineering Lab

## Run the order delivery pipeline locally

Start PostgreSQL and Redis. On a fresh setup, create the orders database and apply the four migrations in order.

```sh
docker compose up -d --wait postgres redis
docker compose exec -T postgres createdb -U wallet platform_orders_lab
cat src/migrations/1-create-platform-orders.table.sql \
    src/migrations/2-create-outbox.table.sql \
    src/migrations/3-create-inbox-and-order-documents.table.sql \
    src/migrations/4-add-outbox-traceparent.sql \
  | docker compose exec -T postgres psql -U wallet -d platform_orders_lab \
      -v ON_ERROR_STOP=1 --single-transaction -f -
```

Reuse the migrated database on later runs. Install dependencies with `npm ci` and build once with `npm run build`.

In three terminals, set the same database URL and run one command per terminal.

```sh
export DATABASE_URL=postgresql://wallet:wallet@127.0.0.1:55432/platform_orders_lab
```

1. `npm run start:api` starts the HTTP API. Set `PORT` to override port `3000`.
2. `npm run start:worker` starts the order document worker.
3. `npm run start:relay` starts the relay. Run a single relay process because it reads pending outbox rows without claiming them.

The relay and worker share `REDIS_HOST`, `REDIS_PORT`, and `ORDER_QUEUE_NAME`. The defaults are `127.0.0.1`, `6379`, and `order-documents`.

`npm test` includes a smoke test that launches all three entrypoints and prints the order ID and the resulting PostgreSQL rows.

## Tracing one order

Each entrypoint starts OpenTelemetry before any application code loads. The project compiles to CommonJS (`module: NodeNext` without `"type": "module"`), so the npm scripts preload the SDK with `node --require ./dist/telemetry/preload.js`, not `--import`. `AppModule` only shuts the SDK down and never starts it a second time.

Spans are exported with the standard `OTEL_*` variables, for example `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`. The service name is `orders-api`, `orders-relay`, or `orders-worker` unless `OTEL_SERVICE_NAME` overrides it.

One confirmed order produces this trace:

```text
orders.confirm            (API, HTTP confirm)
└─ outbox.write           (API, inside the confirming transaction)
   └─ outbox.relay        (relay, parent taken from outbox.traceparent)
      ├─ outbox.read
      └─ outbox.queue.add (traceparent copied into the job data)
         └─ orders.worker.process  (worker, parent taken from the job data)
            └─ orders.document.handle
```

PostgreSQL and BullMQ do not carry trace context between processes. The API writes a W3C `traceparent` into `outbox.traceparent` in the same transaction as the confirmation, the relay extracts it and puts its own `traceparent` into the job data, and the worker extracts that before starting its span. The propagator is fixed to W3C trace context, so no baggage travels with it. A `traceparent` only links spans: it is not a client identity and grants no access.

Spans carry `order.id`, `event.id`, `queue.job.id`, and `result.status`. They never carry the amount, the request body, or HTTP headers. No auto-instrumentation is installed.

### Reading latency from one trace

`src/tests/order-trace.test.ts` confirms an order, lets the relay enqueue the job, keeps the worker off for 1.5 s, then starts it. Spans from all three processes go to a small OTLP/JSON collector in the test process. The test checks the shared trace ID and every parent link, records BullMQ's `job.timestamp`, `processedOn`, and `finishedOn`, and concludes that the time went to waiting for a worker (`processedOn - timestamp`), not to the handler. It compares intervals and uses a timeout instead of expecting exact milliseconds.

Treat these values as bounds, not exact instants:

- `outbox.created_at` is PostgreSQL `now()`, the start time of the confirming transaction, not its commit time.
- `outbox.published_at` is set by a separate statement after `queue.add()` returned, so it is later than the moment Redis accepted the job.
- `job.timestamp`, `processedOn`, and `finishedOn` are millisecond timestamps from the relay and worker clocks. Across hosts they are only as accurate as clock synchronization.
- `outbox.read` reports when the relay's `SELECT` ran. The span is recorded after the query returns, because the parent context is only known from the row it reads.
