import "reflect-metadata";
import assert from "node:assert/strict";
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { on, once } from "node:events";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { after, before, describe, test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { Queue, QueueEvents } from "bullmq";
import { GenericContainer, type StartedTestContainer } from "testcontainers";
import { DataSource } from "typeorm";
import type { OutboxEvent } from "../app/outbox-relay";
import { startTraceCollector } from "./fixtures/trace-collector";

const redisPort = 6379;
const stepTimeout = 10_000;
// Long enough to dominate scheduling noise, short enough to keep the test bounded.
const workerHold = 1_500;
const amount = "100.50";

type CollectedSpan = Awaited<ReturnType<typeof startTraceCollector>>["spans"][number];

const nanosToMs = (nanos: string) => Number(BigInt(nanos) / 1_000n) / 1_000;
const durationMs = (span: CollectedSpan) => nanosToMs(span.endTimeUnixNano) - nanosToMs(span.startTimeUnixNano);
const attribute = (span: CollectedSpan, key: string) =>
  span.attributes.find((entry) => entry.key === key)?.value.stringValue;

async function stopProcess(child: ChildProcess, signal: NodeJS.Signals) {
  if (!child.pid || child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, "exit", { signal: AbortSignal.timeout(stepTimeout) });
  child.kill(signal);
  try {
    const [code, receivedSignal] = await exited;
    assert.ok(code === 0 || receivedSignal === signal, `Process did not shut down on ${signal}`);
  } catch (error) {
    child.kill("SIGKILL");
    throw error;
  }
}

describe("Order trace across API, relay, and worker", { timeout: 120_000 }, () => {
  let postgres: StartedPostgreSqlContainer;
  let redis: StartedTestContainer;
  let db: DataSource;

  before(async () => {
    postgres = await new PostgreSqlContainer("postgres:16-alpine").start();
    redis = await new GenericContainer("redis:7-alpine").withExposedPorts(redisPort).start();
    db = new DataSource({ type: "postgres", url: postgres.getConnectionUri() });
    await db.initialize();
    for (const file of [
      "1-create-platform-orders.table.sql",
      "2-create-outbox.table.sql",
      "3-create-inbox-and-order-documents.table.sql",
      "4-add-outbox-traceparent.sql",
    ]) {
      await db.query(await readFile(resolve(process.cwd(), "src/migrations", file), "utf8"));
    }
  });

  after(async () => {
    try {
      if (db?.isInitialized) await db.destroy();
    } finally {
      try {
        await redis?.stop();
      } finally {
        await postgres?.stop();
      }
    }
  });

  test("The trace shows that a delayed worker start, not the handler, caused the latency", async (t) => {
    const collector = await startTraceCollector();
    const queueName = `orders-trace-${randomUUID()}`;
    const host = redis.getHost();
    const port = redis.getMappedPort(redisPort);
    const { OTEL_SERVICE_NAME: _ignored, ...inherited } = process.env;
    const env = {
      ...inherited,
      DATABASE_URL: postgres.getConnectionUri(),
      REDIS_HOST: host,
      REDIS_PORT: String(port),
      ORDER_QUEUE_NAME: queueName,
      PORT: "0",
      // Each child process exports its own spans to the collector in this process.
      OTEL_TRACES_EXPORTER: "otlp",
      OTEL_EXPORTER_OTLP_TRACES_PROTOCOL: "http/json",
      OTEL_EXPORTER_OTLP_TRACES_ENDPOINT: collector.endpoint,
      OTEL_BSP_SCHEDULE_DELAY: "100",
      OTEL_METRICS_EXPORTER: "none",
      OTEL_LOGS_EXPORTER: "none",
    };
    const queue = new Queue<OutboxEvent>(queueName, { connection: { host, port } });
    const events = new QueueEvents(queueName, { connection: { host, port }, lastEventId: "0-0" });
    queue.on("error", (error) => t.diagnostic(error.message));
    events.on("error", (error) => t.diagnostic(error.message));
    const children: { child: ChildProcess; signal: NodeJS.Signals }[] = [];

    function start(entry: string, signal: NodeJS.Signals) {
      const child = spawn(process.execPath, [
        "--require", resolve(__dirname, "../telemetry/preload.js"),
        resolve(__dirname, "..", entry),
      ], { env, stdio: ["ignore", "pipe", "pipe"] });
      children.push({ child, signal });
      child.on("error", (error) => t.diagnostic(`${entry}: ${error.message}`));
      child.stderr?.on("data", (data: Buffer) => t.diagnostic(`${entry}: ${data.toString().trim()}`));
      return child;
    }

    async function stopAll() {
      const stopped = await Promise.allSettled(children.map(({ child, signal }) => stopProcess(child, signal)));
      children.length = 0;
      for (const result of stopped) {
        if (result.status === "rejected") throw result.reason;
      }
    }

    try {
      await Promise.all([queue.waitUntilReady(), events.waitUntilReady()]);

      // 1. Confirm the order through the API and let the relay enqueue the job.
      const api = start("main.js", "SIGTERM");
      assert.ok(api.stdout);
      const lines = createInterface({ input: api.stdout });
      let baseUrl: string | undefined;
      try {
        for await (const [line] of on(lines, "line", { signal: AbortSignal.timeout(stepTimeout), close: ["close"] })) {
          baseUrl = /^Server is running on (https?:\/\/\S+)$/.exec(line)?.[1];
          if (baseUrl) break;
        }
      } finally {
        lines.close();
        api.stdout.resume();
      }
      assert.ok(baseUrl, "API should report the bound port");

      const created = await fetch(new URL("/orders", baseUrl), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ idempotencyKey: randomUUID(), amount }),
        signal: AbortSignal.timeout(stepTimeout),
      });
      assert.equal(created.status, 201);
      const { id: orderId } = await created.json() as { id: string };
      const confirmed = await fetch(new URL(`/orders/${orderId}/confirm`, baseUrl), {
        method: "POST",
        headers: { "x-client-note": "must-not-reach-spans" },
        signal: AbortSignal.timeout(stepTimeout),
      });
      assert.equal(confirmed.status, 200);
      await confirmed.json();

      const [outboxRow] = await db.query<{ id: string; traceparent: string | null }[]>(
        "SELECT id, traceparent FROM outbox WHERE order_id = $1",
        [orderId],
      );
      assert.ok(outboxRow);
      const eventId = outboxRow.id;
      assert.match(outboxRow.traceparent ?? "", /^00-[0-9a-f]{32}-[0-9a-f]{16}-01$/);

      const queued = once(events, `waiting:${eventId}`, { signal: AbortSignal.timeout(stepTimeout) });
      start("relay-main.js", "SIGINT").stdout?.resume();
      await queued;

      // 2. Hold the worker off for a noticeable but bounded interval.
      const job = await queue.getJob(eventId);
      assert.ok(job);
      assert.equal(await job.getState(), "waiting");
      await delay(workerHold);
      assert.equal(await job.getState(), "waiting", "Nothing should process the job while the worker is off");

      // 3. Start the worker and wait for the document.
      start("worker-main.js", "SIGTERM").stdout?.resume();
      await job.waitUntilFinished(events, stepTimeout);
      const documents = await db.query<{ source_event_id: string }[]>(
        "SELECT source_event_id FROM order_documents WHERE order_id = $1",
        [orderId],
      );
      assert.deepEqual(documents, [{ source_event_id: eventId }]);

      // Wait until the relay has marked the row so its span is complete, then flush every process.
      const publishDeadline = AbortSignal.timeout(stepTimeout);
      let outbox = await db.query<{ created_at: Date; published_at: Date | null }[]>(
        "SELECT created_at, published_at FROM outbox WHERE id = $1",
        [eventId],
      );
      while (outbox[0].published_at === null) {
        await delay(25, undefined, { signal: publishDeadline });
        outbox = await db.query("SELECT created_at, published_at FROM outbox WHERE id = $1", [eventId]);
      }
      await stopAll();

      // 4. Spans from three processes, collected over OTLP.
      const expected = [
        "orders.confirm",
        "outbox.write",
        "outbox.relay",
        "outbox.read",
        "outbox.queue.add",
        "orders.worker.process",
        "orders.document.handle",
      ] as const;
      const deadline = AbortSignal.timeout(stepTimeout);
      const forEvent = () => collector.spans.filter((span) => attribute(span, "event.id") === eventId);
      while (!expected.every((name) => forEvent().some((span) => span.name === name))) {
        await delay(50, undefined, { signal: deadline });
      }
      assert.deepEqual(collector.errors, []);
      const spans = Object.fromEntries(expected.map((name) => {
        const matches = forEvent().filter((span) => span.name === name);
        assert.equal(matches.length, 1, `Expected exactly one ${name} span`);
        return [name, matches[0]];
      })) as Record<(typeof expected)[number], CollectedSpan>;

      // 5a. One trace, linked across processes through PostgreSQL and BullMQ.
      const traceId = spans["orders.confirm"].traceId;
      for (const span of Object.values(spans)) assert.equal(span.traceId, traceId, span.name);
      assert.equal(outboxRow.traceparent?.split("-")[1], traceId);

      const parentOf = (child: CollectedSpan) => child.parentSpanId || undefined;
      assert.equal(parentOf(spans["orders.confirm"]), undefined);
      assert.equal(parentOf(spans["outbox.write"]), spans["orders.confirm"].spanId);
      assert.equal(parentOf(spans["outbox.relay"]), spans["outbox.write"].spanId);
      assert.equal(parentOf(spans["outbox.read"]), spans["outbox.relay"].spanId);
      assert.equal(parentOf(spans["outbox.queue.add"]), spans["outbox.relay"].spanId);
      assert.equal(parentOf(spans["orders.worker.process"]), spans["outbox.queue.add"].spanId);
      assert.equal(parentOf(spans["orders.document.handle"]), spans["orders.worker.process"].spanId);

      assert.deepEqual(
        Object.fromEntries(Object.entries(spans).map(([name, span]) => [name, span.service])),
        {
          "orders.confirm": "orders-api",
          "outbox.write": "orders-api",
          "outbox.relay": "orders-relay",
          "outbox.read": "orders-relay",
          "outbox.queue.add": "orders-relay",
          "orders.worker.process": "orders-worker",
          "orders.document.handle": "orders-worker",
        },
      );

      // Identifiers and status only: no amount, request body, or arbitrary headers.
      for (const span of Object.values(spans)) {
        assert.equal(attribute(span, "order.id"), orderId, span.name);
        assert.equal(attribute(span, "result.status"), "success", span.name);
        for (const { key, value } of span.attributes) {
          assert.doesNotMatch(key, /amount|body|header|traceparent/i, `${span.name}.${key}`);
          assert.notEqual(value.stringValue, amount, `${span.name}.${key}`);
          assert.notEqual(value.stringValue, "must-not-reach-spans", `${span.name}.${key}`);
        }
      }
      for (const name of ["outbox.queue.add", "orders.worker.process", "orders.document.handle"] as const) {
        assert.equal(attribute(spans[name], "queue.job.id"), job.id, name);
      }

      // 5b. BullMQ's own timestamps (ms, client clocks on one host).
      const finished = await queue.getJob(eventId);
      assert.ok(finished?.processedOn && finished.finishedOn);
      const queueWait = finished.processedOn - finished.timestamp;
      const jobRun = finished.finishedOn - finished.processedOn;
      const handler = durationMs(spans["orders.document.handle"]);
      const spanGap =
        nanosToMs(spans["orders.worker.process"].startTimeUnixNano) -
        nanosToMs(spans["outbox.queue.add"].endTimeUnixNano);

      t.diagnostic(JSON.stringify({
        orderId,
        eventId,
        traceId,
        jobId: finished.id,
        job: { timestamp: finished.timestamp, processedOn: finished.processedOn, finishedOn: finished.finishedOn },
        ms: { workerHold, queueWait, jobRun, handlerSpan: handler, queueAddToWorkerSpan: spanGap },
        // Approximate bounds only: created_at is the confirming transaction's now(), not its commit;
        // published_at is set after queue.add() returned, not the moment Redis accepted the job.
        outboxBounds: {
          createdAtTransactionStart: outbox[0].created_at.toISOString(),
          publishedAtAfterEnqueue: outbox[0].published_at?.toISOString(),
        },
      }));

      // Conclusion: the time went to waiting for a worker, not to the handler.
      assert.ok(queueWait >= workerHold, `queue wait ${queueWait}ms should cover the ${workerHold}ms hold`);
      assert.ok(spanGap >= workerHold, `span gap ${spanGap}ms should cover the ${workerHold}ms hold`);
      assert.ok(queueWait > 3 * jobRun, `queue wait ${queueWait}ms should dominate job run ${jobRun}ms`);
      assert.ok(queueWait > 3 * handler, `queue wait ${queueWait}ms should dominate handler ${handler}ms`);
      assert.ok(handler <= durationMs(spans["orders.worker.process"]));
    } finally {
      try {
        await stopAll();
      } finally {
        try {
          await events.close();
        } finally {
          try {
            await queue.close();
          } finally {
            await collector.close();
          }
        }
      }
    }
  });
});
