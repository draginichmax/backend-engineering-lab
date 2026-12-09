import "reflect-metadata";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { after, before, beforeEach, describe, test } from "node:test";
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { DataSource } from "typeorm";
import { OutboxRelay, type EventPublisher, type OutboxEvent } from "../app/outbox-relay";
import { PlatformOrder } from "../app/platform-order";
import { PlatformOrderService } from "../app/platform-order.service";

type PublisherMode = "success" | "reject-before-acceptance" | "lose-acknowledgement";

class InMemoryEventPublisher implements EventPublisher {
  readonly received: OutboxEvent[] = [];
  readonly failure = new Error("Simulated publisher failure");

  constructor(public mode: PublisherMode = "success") {}

  async publish(event: OutboxEvent): Promise<void> {
    if (this.mode === "reject-before-acceptance") throw this.failure;
    this.received.push(event);
    if (this.mode === "lose-acknowledgement") throw this.failure;
  }
}

describe("Outbox relay", { timeout: 120_000 }, () => {
  let container: StartedPostgreSqlContainer;
  let db: DataSource;

  before(async () => {
    container = await new PostgreSqlContainer("postgres:16-alpine").start();
    db = new DataSource({
      type: "postgres",
      url: container.getConnectionUri(),
      entities: [PlatformOrder],
    });
    await db.initialize();
    for (const file of ["1-create-platform-orders.table.sql", "2-create-outbox.table.sql", "4-add-outbox-traceparent.sql"]) {
      const migrationPath = resolve(process.cwd(), "src/migrations", file);
      await db.query(await readFile(migrationPath, "utf8"));
    }
  });

  beforeEach(async () => {
    await db.query("TRUNCATE outbox, platform_orders");
  });

  after(async () => {
    try {
      if (db?.isInitialized) await db.destroy();
    } finally {
      await container?.stop();
    }
  });

  async function seedEvent(): Promise<OutboxEvent> {
    const orders = new PlatformOrderService(db.getRepository(PlatformOrder));
    const order = await orders.createOrder(randomUUID(), "100.50");
    await orders.transitionOrder(order.id, "confirmed");
    const [row] = await db.query<{ id: string }[]>("SELECT id FROM outbox WHERE order_id = $1", [order.id]);
    return {
      id: row.id,
      orderId: order.id,
      eventType: "order.confirmed",
      payload: { orderId: order.id, amount: "100.50" },
    };
  }

  async function publishedAt(id: string): Promise<Date | null> {
    const [row] = await db.query<{ published_at: Date | null }[]>(
      "SELECT published_at FROM outbox WHERE id = $1",
      [id],
    );
    return row.published_at;
  }

  test("Successful delivery marks the event and skips it on the next pass", async () => {
    const event = await seedEvent();
    const publisher = new InMemoryEventPublisher();
    const relay = new OutboxRelay(db, publisher);

    await relay.runOnce();
    assert.deepEqual(publisher.received, [event]);
    assert.ok((await publishedAt(event.id)) instanceof Date);

    await relay.runOnce();
    assert.deepEqual(publisher.received, [event]);
  });

  test("Rejection before acceptance leaves the event pending for the next pass", async () => {
    const event = await seedEvent();
    const publisher = new InMemoryEventPublisher("reject-before-acceptance");
    const relay = new OutboxRelay(db, publisher);

    await assert.rejects(() => relay.runOnce(), (error) => error === publisher.failure);
    assert.deepEqual(publisher.received, []);
    assert.equal(await publishedAt(event.id), null);

    publisher.mode = "success";
    await relay.runOnce();
    assert.deepEqual(publisher.received, [event]);
    assert.ok((await publishedAt(event.id)) instanceof Date);
  });

  test("A lost acknowledgement causes a new relay to deliver the same event ID again", async () => {
    const event = await seedEvent();
    const publisher = new InMemoryEventPublisher("lose-acknowledgement");
    const relay = new OutboxRelay(db, publisher);

    await assert.rejects(() => relay.runOnce(), (error) => error === publisher.failure);
    assert.deepEqual(publisher.received, [event]);
    assert.equal(await publishedAt(event.id), null);

    publisher.mode = "success";
    await new OutboxRelay(db, publisher).runOnce();
    assert.deepEqual(publisher.received, [event, event]);
    assert.ok((await publishedAt(event.id)) instanceof Date);
  });
});
