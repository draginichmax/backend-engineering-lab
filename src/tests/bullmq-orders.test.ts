import "reflect-metadata";
import assert from "node:assert/strict";
import { fork, spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { on, once } from "node:events";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { after, before, beforeEach, describe, test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { Queue, QueueEvents, Worker, type Processor } from "bullmq";
import { GenericContainer, type StartedTestContainer } from "testcontainers";
import { DataSource } from "typeorm";
import { BullMqEventPublisher } from "../app/bullmq-event-publisher";
import { OrderDocumentHandler } from "../app/order-document-handler";
import { createOrderProcessor, createOrderWorker } from "../app/order-worker";
import { OutboxRelay, type OutboxEvent } from "../app/outbox-relay";
import { PlatformOrder } from "../app/platform-order";
import { PlatformOrderService } from "../app/platform-order.service";
import { replayFailedOrderJob } from "../app/replay-failed-order-job";

const redisPort = 6379;
const jobTimeout = 10_000;
const amount = "100.50";
const recoveryTimeout = 25_000;

async function killWorker(child: ChildProcess): Promise<NodeJS.Signals | null> {
  if (!child.pid || child.exitCode !== null || child.signalCode !== null) return child.signalCode;

  const exited = once(child, "exit", { signal: AbortSignal.timeout(jobTimeout) });
  child.kill("SIGKILL");
  const [, signal] = await exited;
  return signal;
}

async function stopProcess(child: ChildProcess, signal: NodeJS.Signals) {
  if (!child.pid || child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, "exit", { signal: AbortSignal.timeout(jobTimeout) });
  child.kill(signal);
  try {
    const [code, receivedSignal] = await exited;
    assert.ok(code === 0 || receivedSignal === signal, `Process did not shut down on ${signal}`);
  } catch (error) {
    await killWorker(child);
    throw error;
  }
}

describe("BullMQ order delivery", { timeout: 120_000 }, () => {
  let postgres: StartedPostgreSqlContainer;
  let redis: StartedTestContainer;
  let db: DataSource;

  before(async () => {
    postgres = await new PostgreSqlContainer("postgres:16-alpine").start();
    redis = await new GenericContainer("redis:7-alpine").withExposedPorts(redisPort).start();
    db = new DataSource({
      type: "postgres",
      url: postgres.getConnectionUri(),
      entities: [PlatformOrder],
    });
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

  beforeEach(async () => {
    await db.query("TRUNCATE order_documents, inbox, outbox, platform_orders");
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

  async function confirmOrder(): Promise<OutboxEvent> {
    const orders = new PlatformOrderService(db.getRepository(PlatformOrder));
    const order = await orders.createOrder(randomUUID(), amount);
    await orders.transitionOrder(order.id, "confirmed");
    const [event] = await db.query<OutboxEvent[]>(
      `SELECT id, order_id AS "orderId", event_type AS "eventType", payload
       FROM outbox WHERE order_id = $1`,
      [order.id],
    );
    return event;
  }

  async function openQueue(
    t: TestContext,
    wrapProcessor?: (processor: Processor<unknown, void>) => Processor<unknown, void>,
  ) {
    const queueName = `orders-${randomUUID()}`;
    const address = { host: redis.getHost(), port: redis.getMappedPort(redisPort) };
    const workerConnection = { ...address, maxRetriesPerRequest: null };
    const queue = new Queue<OutboxEvent>(queueName, {
      connection: { ...address, maxRetriesPerRequest: 1, enableOfflineQueue: false },
    });
    let queueEvents: QueueEvents | undefined;
    let worker: Worker<unknown, void> | undefined;
    t.after(async () => {
      try {
        await worker?.close();
      } finally {
        try {
          await queueEvents?.close();
        } finally {
          await queue.close();
        }
      }
    });

    queueEvents = new QueueEvents(queueName, { connection: workerConnection });
    const handler = new OrderDocumentHandler(db);
    worker = wrapProcessor
      ? new Worker(queueName, wrapProcessor(createOrderProcessor(handler)), {
          connection: workerConnection,
          autorun: false,
        })
      : createOrderWorker(queueName, workerConnection, handler);

    const errors: Error[] = [];
    const reportError = (error: Error) => {
      errors.push(error);
      t.diagnostic(error.stack ?? error.message);
    };
    queue.on("error", reportError);
    queueEvents.on("error", reportError);
    worker.on("error", reportError);
    worker.on("failed", (job, error) => {
      t.diagnostic(`Job ${job?.id} failed on attempt ${job?.attemptsMade}: ${error.message}`);
    });
    await Promise.all([queue.waitUntilReady(), queueEvents.waitUntilReady(), worker.waitUntilReady()]);

    const startWorker = () => {
      void worker.run().catch(reportError);
    };
    return { queue, queueEvents, startWorker, errors };
  }

  async function readEffects() {
    const inbox = await db.query<{ event_id: string }[]>("SELECT event_id FROM inbox");
    const documents = await db.query<{ order_id: string; source_event_id: string; amount: string }[]>(
      "SELECT order_id, source_event_id, amount FROM order_documents",
    );
    return { inbox, documents };
  }

  async function assertProcessed(event: OutboxEvent) {
    assert.deepEqual(await readEffects(), {
      inbox: [{ event_id: event.id }],
      documents: [{ order_id: event.orderId, source_event_id: event.id, amount }],
    });
  }

  test("Confirmation reaches PostgreSQL through relay, Redis, and the worker", async (t) => {
    const { queue, queueEvents, startWorker, errors } = await openQueue(t);
    const event = await confirmOrder();
    await new OutboxRelay(db, new BullMqEventPublisher(queue)).runOnce();

    const [row] = await db.query<{ published_at: Date | null }[]>(
      "SELECT published_at FROM outbox WHERE id = $1",
      [event.id],
    );
    assert.ok(row.published_at instanceof Date);
    assert.deepEqual(await readEffects(), { inbox: [], documents: [] });

    const job = await queue.getJob(event.id);
    assert.ok(job);
    assert.deepEqual(job.data, event);
    const completed = job.waitUntilFinished(queueEvents, jobTimeout);
    startWorker();
    await completed;

    await assertProcessed(event);
    assert.deepEqual(errors, []);
  });

  test("Two different queue jobs with one event ID produce only one document", async (t) => {
    const processedJobIds: Array<string | undefined> = [];
    const { queue, queueEvents, startWorker, errors } = await openQueue(t, (process) => async (job) => {
      processedJobIds.push(job.id);
      await process(job);
    });
    const event = await confirmOrder();
    const first = await queue.add("order.confirmed", event, { jobId: randomUUID() });
    const second = await queue.add("order.confirmed", event, { jobId: randomUUID() });
    assert.notEqual(first.id, second.id);

    const completed = Promise.all([
      first.waitUntilFinished(queueEvents, jobTimeout),
      second.waitUntilFinished(queueEvents, jobTimeout),
    ]);
    startWorker();
    await completed;

    assert.deepEqual(new Set(processedJobIds), new Set([first.id, second.id]));
    assert.equal(processedJobIds.length, 2);
    await assertProcessed(event);
    assert.deepEqual(errors, []);
  });

  test("BullMQ retries a temporary processor failure and creates one document", async (t) => {
    const attempts: number[] = [];
    const { queue, queueEvents, startWorker, errors } = await openQueue(t, (process) => async (job) => {
      attempts.push(job.attemptsMade);
      if (attempts.length === 1) throw new Error("Simulated temporary processor failure");
      await process(job);
    });
    const event = await confirmOrder();
    await new BullMqEventPublisher(queue).publish(event);
    const job = await queue.getJob(event.id);
    assert.ok(job);
    assert.equal(job.opts.attempts, 3);

    const completed = job.waitUntilFinished(queueEvents, jobTimeout);
    startWorker();
    await completed;

    assert.deepEqual(attempts, [0, 1]);
    assert.equal((await queue.getJob(event.id))?.attemptsMade, 2);
    await assertProcessed(event);
    assert.deepEqual(errors, []);
  });

  test("An exhausted job stays failed until replay completes the same job", async (t) => {
    const failure = new Error("Order processor unavailable");
    let unavailable = true;
    const attempts: number[] = [];
    const { queue, queueEvents, startWorker, errors } = await openQueue(t, (process) => async (job) => {
      attempts.push(job.attemptsMade);
      if (unavailable) throw failure;
      await process(job);
    });

    const event = await confirmOrder();
    await new OutboxRelay(db, new BullMqEventPublisher(queue)).runOnce();
    const queued = await queue.getJob(event.id);
    assert.ok(queued?.id);
    const jobId = queued.id;

    const finalFailure = assert.rejects(queued.waitUntilFinished(queueEvents, jobTimeout), {
      message: failure.message,
    });
    startWorker();
    await finalFailure;

    assert.deepEqual(attempts, [0, 1, 2]);
    const failed = await queue.getJob(jobId);
    assert.ok(failed);
    assert.equal(await failed.getState(), "failed");
    assert.equal(failed.attemptsMade, 3);
    assert.equal(failed.failedReason, failure.message);
    assert.deepEqual(await readEffects(), { inbox: [], documents: [] });
    const [outbox] = await db.query<{ published_at: Date | null }[]>(
      "SELECT published_at FROM outbox WHERE id = $1",
      [event.id],
    );
    assert.ok(outbox.published_at instanceof Date);

    unavailable = false;
    await replayFailedOrderJob(queue, jobId);

    const replayed = await queue.getJob(jobId);
    assert.ok(replayed);
    await replayed.waitUntilFinished(queueEvents, jobTimeout);
    const completed = await queue.getJob(jobId);
    assert.ok(completed);
    assert.equal(await completed.getState(), "completed");
    assert.equal(completed.id, jobId);
    assert.equal(completed.data.id, event.id);
    assert.deepEqual(attempts, [0, 1, 2, 3]);
    await assertProcessed(event);

    const effects = await readEffects();
    await assert.rejects(() => replayFailedOrderJob(queue, jobId), {
      message: `Cannot replay order job ${jobId} in state completed`,
    });
    const missingId = randomUUID();
    await assert.rejects(() => replayFailedOrderJob(queue, missingId), {
      message: `Order job ${missingId} does not exist`,
    });
    assert.equal(await completed.getState(), "completed");
    assert.deepEqual(attempts, [0, 1, 2, 3]);
    assert.deepEqual(await readEffects(), effects);
    assert.deepEqual(errors, []);
  });

  test("A stalled job is recovered after SIGKILL without creating a second document", async (t) => {
    const queueName = `orders-crash-${randomUUID()}`;
    const host = redis.getHost();
    const port = redis.getMappedPort(redisPort);
    const queue = new Queue<OutboxEvent>(queueName, {
      connection: { host, port, maxRetriesPerRequest: 1, enableOfflineQueue: false },
    });
    const queueEvents = new QueueEvents(queueName, { connection: { host, port } });
    queue.on("error", (error) => t.diagnostic(error.message));
    queueEvents.on("error", (error) => t.diagnostic(error.message));
    const children: ChildProcess[] = [];

    function startChild(pauseAfterCommit: boolean) {
      const child = fork(resolve(__dirname, "fixtures/order-worker-process.js"),
        pauseAfterCommit ? ["--pause-after-commit"] : [], {
          env: {
            ...process.env,
            TEST_DATABASE_URL: postgres.getConnectionUri(),
            TEST_REDIS_HOST: host,
            TEST_REDIS_PORT: String(port),
            TEST_QUEUE_NAME: queueName,
          },
          stdio: ["ignore", "ignore", "pipe", "ipc"],
        });
      children.push(child);
      child.on("error", (error) => t.diagnostic(error.message));
      child.stderr?.on("data", (output: Buffer) => t.diagnostic(output.toString().trim()));
      return child;
    }

    async function readCommittedRows() {
      const inbox = await db.query("SELECT event_id, processed_at FROM inbox");
      const documents = await db.query("SELECT id, order_id, source_event_id, amount, created_at FROM order_documents");
      return { inbox, documents };
    }

    try {
      await Promise.all([queue.waitUntilReady(), queueEvents.waitUntilReady()]);
      const event = await confirmOrder();
      const first = startChild(true);
      const [[firstCommit]] = await Promise.all([
        once(first, "message", { signal: AbortSignal.timeout(jobTimeout) }),
        new OutboxRelay(db, new BullMqEventPublisher(queue)).runOnce(),
      ]);

      const job = await queue.getJob(event.id);
      assert.ok(job);
      const expectedCommit = { type: "handler-committed", jobId: job.id, eventId: event.id };
      assert.deepEqual(firstCommit, expectedCommit);
      await assertProcessed(event);
      const committed = await readCommittedRows();
      assert.equal(await job.getState(), "active");
      assert.equal(await killWorker(first), "SIGKILL");

      const replacement = startChild(false);
      const [[secondCommit]] = await Promise.all([
        once(replacement, "message", { signal: AbortSignal.timeout(recoveryTimeout) }),
        job.waitUntilFinished(queueEvents, recoveryTimeout),
      ]);

      assert.deepEqual(secondCommit, expectedCommit);
      assert.equal(await job.getState(), "completed");
      assert.deepEqual(await readCommittedRows(), committed);
    } finally {
      try {
        const stopped = await Promise.allSettled(children.map(killWorker));
        for (const result of stopped) {
          if (result.status === "rejected") throw result.reason;
        }
      } finally {
        try {
          await queueEvents.close();
        } finally {
          await queue.close();
        }
      }
    }
  });

  test("Separate API, relay, and worker processes deliver a confirmed order", async (t) => {
    const queueName = `orders-smoke-${randomUUID()}`;
    const host = redis.getHost();
    const port = redis.getMappedPort(redisPort);
    const env = {
      ...process.env,
      DATABASE_URL: postgres.getConnectionUri(),
      REDIS_HOST: host,
      REDIS_PORT: String(port),
      ORDER_QUEUE_NAME: queueName,
      PORT: "0",
    };
    const queue = new Queue<OutboxEvent>(queueName, { connection: { host, port } });
    const events = new QueueEvents(queueName, { connection: { host, port }, lastEventId: "0-0" });
    queue.on("error", (error) => t.diagnostic(error.message));
    events.on("error", (error) => t.diagnostic(error.message));
    const children: { child: ChildProcess; signal: NodeJS.Signals }[] = [];

    function start(entry: string, signal: NodeJS.Signals) {
      const child = spawn(process.execPath, [resolve(__dirname, "..", entry)], {
        env,
        stdio: ["ignore", "pipe", "pipe"],
      });
      children.push({ child, signal });
      child.on("error", (error) => t.diagnostic(`${entry}: ${error.message}`));
      child.stderr?.on("data", (data: Buffer) => t.diagnostic(`${entry}: ${data.toString().trim()}`));
      return child;
    }

    try {
      await Promise.all([queue.waitUntilReady(), events.waitUntilReady()]);
      const api = start("main.js", "SIGTERM");
      assert.ok(api.stdout);
      const lines = createInterface({ input: api.stdout });
      let baseUrl: string | undefined;
      try {
        for await (const [line] of on(lines, "line", {
          signal: AbortSignal.timeout(jobTimeout),
          close: ["close"],
        })) {
          const ready = /^Server is running on (https?:\/\/\S+)$/.exec(line);
          if (ready) {
            baseUrl = ready[1];
            break;
          }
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
        signal: AbortSignal.timeout(jobTimeout),
      });
      assert.equal(created.status, 201);
      const { id: orderId } = await created.json() as Pick<PlatformOrder, "id">;
      const confirmed = await fetch(new URL(`/orders/${orderId}/confirm`, baseUrl), {
        method: "POST",
        signal: AbortSignal.timeout(jobTimeout),
      });
      assert.equal(confirmed.status, 200);
      await confirmed.json();

      const readOutbox = () => db.query<{ id: string; event_type: string; published_at: Date | null }[]>(
        "SELECT id, event_type, published_at FROM outbox WHERE order_id = $1",
        [orderId],
      );
      const pending = await readOutbox();
      assert.equal(pending.length, 1);
      const [event] = pending;
      assert.equal(event.event_type, "order.confirmed");
      assert.equal(event.published_at, null);

      start("worker-main.js", "SIGTERM").stdout?.resume();
      const queued = once(events, `waiting:${event.id}`, { signal: AbortSignal.timeout(jobTimeout) });
      start("relay-main.js", "SIGINT").stdout?.resume();
      await queued;
      const job = await queue.getJob(event.id);
      assert.ok(job);
      await job.waitUntilFinished(events, jobTimeout);

      const stored = await db.getRepository(PlatformOrder).findOneByOrFail({ id: orderId });
      assert.equal(stored.status, "confirmed");
      // Worker completion and the relay's PostgreSQL update can finish in either order.
      const publicationDeadline = AbortSignal.timeout(jobTimeout);
      let outbox = await readOutbox();
      while (outbox[0]?.published_at === null) {
        await delay(25, undefined, { signal: publicationDeadline });
        outbox = await readOutbox();
      }
      assert.equal(outbox.length, 1);
      assert.equal(outbox[0].id, event.id);
      assert.ok(outbox[0].published_at instanceof Date);
      const effects = await readEffects();
      assert.deepEqual(effects, {
        inbox: [{ event_id: event.id }],
        documents: [{ order_id: orderId, source_event_id: event.id, amount }],
      });
      t.diagnostic(JSON.stringify({ orderId, status: stored.status, outbox, ...effects }));
    } finally {
      try {
        const stopped = await Promise.allSettled(children.map(({ child, signal }) => stopProcess(child, signal)));
        for (const result of stopped) {
          if (result.status === "rejected") throw result.reason;
        }
      } finally {
        try {
          await events.close();
        } finally {
          await queue.close();
        }
      }
    }
  });
});
