import "reflect-metadata";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import {
  after,
  before,
  beforeEach,
  describe,
  test,
  type TestContext,
} from "node:test";
import {
  PostgreSqlContainer,
  type StartedPostgreSqlContainer,
} from "@testcontainers/postgresql";
import { Queue, QueueEvents, Worker } from "bullmq";
import { GenericContainer, type StartedTestContainer } from "testcontainers";
import { DataSource } from "typeorm";
import { BullMqEventPublisher } from "../app/bullmq-event-publisher";
import { OrderDocumentHandler } from "../app/order-document-handler";
import { createOrderWorker } from "../app/order-worker";
import { type OutboxEvent } from "../app/outbox-relay";
import { PlatformOrder } from "../app/platform-order";
import { PlatformOrderService } from "../app/platform-order.service";
import { reconcileOrders, type ReconcileResult } from "../app/reconcile-orders";

const redisPort = 6379;
const amount = "100.50";
const jobTimeout = 10_000;

describe("Order reconciliation", { timeout: 120_000 }, () => {
  let postgres: StartedPostgreSqlContainer;
  let redis: StartedTestContainer;
  let db: DataSource;

  before(async () => {
    postgres = await new PostgreSqlContainer("postgres:16-alpine").start();
    redis = await new GenericContainer("redis:7-alpine")
      .withExposedPorts(redisPort)
      .start();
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
      await db.query(
        await readFile(resolve(process.cwd(), "src/migrations", file), "utf8"),
      );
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

  async function openQueue(t: TestContext) {
    const queueName = `reconcile-${randomUUID()}`;
    const address = {
      host: redis.getHost(),
      port: redis.getMappedPort(redisPort),
    };
    const workerConnection = { ...address, maxRetriesPerRequest: null };
    const queue = new Queue<OutboxEvent>(queueName, {
      connection: {
        ...address,
        maxRetriesPerRequest: 1,
        enableOfflineQueue: false,
      },
    });
    const queueEvents = new QueueEvents(queueName, {
      connection: workerConnection,
    });
    const workers: Worker<unknown, void>[] = [];
    t.after(async () => {
      try {
        await Promise.all(workers.map((worker) => worker.close()));
      } finally {
        try {
          await queueEvents.close();
        } finally {
          await queue.close();
        }
      }
    });
    await Promise.all([queue.waitUntilReady(), queueEvents.waitUntilReady()]);
    return { queueName, workerConnection, queue, queueEvents, workers };
  }

  test("Reconciliation republishes lost events and retries failed jobs exactly once", async (t) => {
    const { queueName, workerConnection, queue, queueEvents, workers } =
      await openQueue(t);
    const publisher = new BullMqEventPublisher(queue);
    const [x, y, z] = [
      await confirmOrder(),
      await confirmOrder(),
      await confirmOrder(),
    ];
    await db.query(
      "UPDATE outbox SET published_at = now() - interval '10 minutes'",
    );

    // Z: published, then every attempt fails while the processor is down.
    await publisher.publish(z);
    const zJob = await queue.getJob(z.id);
    assert.ok(zJob);
    const zFailed = assert.rejects(
      zJob.waitUntilFinished(queueEvents, jobTimeout),
      {
        message: "Order processor unavailable",
      },
    );
    const failing = new Worker<unknown, void>(
      queueName,
      async (): Promise<void> => {
        throw new Error("Order processor unavailable");
      },
      { connection: workerConnection },
    );
    workers.push(failing);
    await zFailed;
    await failing.close();

    // Y: published, no worker picks it up. X: marked published, but the job was lost.
    await publisher.publish(y);

    assert.equal(await queue.getJobState(z.id), "failed");
    assert.equal((await queue.getJob(z.id))?.attemptsMade, 3);
    assert.equal(await queue.getJobState(y.id), "waiting");
    assert.equal(await queue.getJob(x.id), undefined);
    const candidates = await db.query<{ id: string }[]>(
      "SELECT id FROM outbox WHERE published_at IS NOT NULL ORDER BY id",
    );
    assert.deepEqual(
      candidates.map((row) => row.id),
      [x.id, y.id, z.id].sort(),
    );
    assert.deepEqual(await db.query("SELECT event_id FROM inbox"), []);

    const byEvent = (results: ReconcileResult[]) =>
      Object.fromEntries(
        results.map(({ eventId, action }) => [eventId, action]),
      );

    // First pass: X is republished, Y is left alone, Z is retried in place.
    const first = await reconcileOrders(db, queue, new Date());
    assert.equal(first.length, 3);
    assert.deepEqual(byEvent(first), {
      [x.id]: "published",
      [y.id]: "in_progress",
      [z.id]: "retried",
    });
    assert.deepEqual(
      (await queue.getJobs()).map((job) => job.id).sort(),
      [x.id, y.id, z.id].sort(),
    );
    const xJob = await queue.getJob(x.id);
    assert.ok(xJob);
    assert.equal(xJob.opts.attempts, 3);

    // Second pass: every job is queued now, so nothing is added or retried.
    const second = await reconcileOrders(db, queue, new Date());
    assert.equal(second.length, 3);
    assert.deepEqual(byEvent(second), {
      [x.id]: "in_progress",
      [y.id]: "in_progress",
      [z.id]: "in_progress",
    });
    assert.deepEqual(
      (await queue.getJobs()).map((job) => job.id).sort(),
      [x.id, y.id, z.id].sort(),
    );

    // The real worker drains the queue: one document per order, nothing duplicated.
    const finished = Promise.all(
      [x, y, z].map(async (event) => {
        const job = await queue.getJob(event.id);
        assert.ok(job);
        return job.waitUntilFinished(queueEvents, jobTimeout);
      }),
    );
    const worker = createOrderWorker(
      queueName,
      workerConnection,
      new OrderDocumentHandler(db),
    );
    workers.push(worker);
    const workerErrors: Error[] = [];
    worker.on("error", (error) => workerErrors.push(error));
    await worker.waitUntilReady();
    void worker.run().catch((error: Error) => workerErrors.push(error));
    await finished;
    assert.deepEqual(workerErrors, []);

    for (const event of [x, y, z]) {
      assert.equal(await queue.getJobState(event.id), "completed");
    }
    const documents = await db.query<
      { order_id: string; source_event_id: string; amount: string }[]
    >(
      "SELECT order_id, source_event_id, amount FROM order_documents ORDER BY order_id",
    );
    assert.deepEqual(
      documents,
      [x, y, z]
        .map((event) => ({
          order_id: event.orderId,
          source_event_id: event.id,
          amount,
        }))
        .sort((a, b) => a.order_id.localeCompare(b.order_id)),
    );
    const inbox = await db.query<{ event_id: string }[]>(
      "SELECT event_id FROM inbox ORDER BY event_id",
    );
    assert.deepEqual(
      inbox.map((row) => row.event_id),
      [x.id, y.id, z.id].sort(),
    );
  });

  test("Reconciliation ignores events that are not candidates", async (t) => {
    const { queue } = await openQueue(t);
    const fresh = await confirmOrder();
    await db.query("UPDATE outbox SET published_at = now() WHERE id = $1", [
      fresh.id,
    ]);
    const processed = await confirmOrder();
    await db.query(
      "UPDATE outbox SET published_at = now() - interval '10 minutes' WHERE id = $1",
      [processed.id],
    );
    await db.query("INSERT INTO inbox (event_id) VALUES ($1)", [processed.id]);

    assert.deepEqual(
      await reconcileOrders(db, queue, new Date(Date.now() - 60_000)),
      [],
    );
  });
});
