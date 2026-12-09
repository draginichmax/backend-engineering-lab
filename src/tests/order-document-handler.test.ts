import "reflect-metadata";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { after, before, beforeEach, describe, test } from "node:test";
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from "@testcontainers/postgresql";
import { DataSource, QueryFailedError } from "typeorm";
import { OrderDocumentHandler } from "../app/order-document-handler";
import { OutboxRelay, type EventPublisher, type OutboxEvent } from "../app/outbox-relay";
import { PlatformOrder } from "../app/platform-order";
import { PlatformOrderService } from "../app/platform-order.service";

interface DocumentRow {
  id: string;
  order_id: string;
  source_event_id: string;
  amount: string;
  created_at: Date;
}

const amount = "100.50";
const emptyEffects = { inbox: [], documents: [] };

describe("Order document handler", { timeout: 120_000 }, () => {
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
    const migrations = [
      "1-create-platform-orders.table.sql",
      "2-create-outbox.table.sql",
      "3-create-inbox-and-order-documents.table.sql",
      "4-add-outbox-traceparent.sql",
    ];
    for (const file of migrations) {
      const migrationPath = resolve(process.cwd(), "src/migrations", file);
      await db.query(await readFile(migrationPath, "utf8"));
    }
  });

  beforeEach(async () => {
    await db.query("TRUNCATE order_documents, inbox, outbox, platform_orders");
  });

  after(async () => {
    try {
      if (db?.isInitialized) await db.destroy();
    } finally {
      await container?.stop();
    }
  });

  async function confirmedEvent(): Promise<OutboxEvent> {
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

  async function readEffects() {
    const inbox = await db.query<{ event_id: string; processed_at: Date }[]>(
      "SELECT event_id, processed_at FROM inbox",
    );
    const documents = await db.query<DocumentRow[]>(
      "SELECT id, order_id, source_event_id, amount, created_at FROM order_documents",
    );
    return { inbox, documents };
  }

  async function assertProcessed(event: OutboxEvent) {
    const effects = await readEffects();
    assert.equal(effects.inbox.length, 1);
    assert.equal(effects.inbox[0].event_id, event.id);
    assert.ok(effects.inbox[0].processed_at instanceof Date);
    assert.equal(effects.documents.length, 1);
    const [document] = effects.documents;
    assert.ok(document.id);
    assert.equal(document.order_id, event.orderId);
    assert.equal(document.source_event_id, event.id);
    assert.equal(document.amount, amount);
    assert.ok(document.created_at instanceof Date);
    return effects;
  }

  async function publishedAt(id: string): Promise<Date | null> {
    const [row] = await db.query<{ published_at: Date | null }[]>(
      "SELECT published_at FROM outbox WHERE id = $1",
      [id],
    );
    return row.published_at;
  }

  test("The first delivery creates one inbox row and one document", async () => {
    const event = await confirmedEvent();
    await new OrderDocumentHandler(db).handle(event);
    await assertProcessed(event);
  });

  test("A new handler instance leaves the processed event and document unchanged", async () => {
    const event = await confirmedEvent();
    await new OrderDocumentHandler(db).handle(event);
    const original = await assertProcessed(event);

    await new OrderDocumentHandler(db).handle(event);
    assert.deepEqual(await readEffects(), original);
  });

  test("20 concurrent deliveries complete and create exactly one document", async () => {
    const event = await confirmedEvent();
    const handler = new OrderDocumentHandler(db);
    const results = await Promise.allSettled(
      Array.from({ length: 20 }, () => handler.handle(event)),
    );
    for (const result of results) {
      if (result.status === "rejected") throw result.reason;
    }
    await assertProcessed(event);
  });

  test("A document insert failure rolls back the inbox and allows delivery to retry", async () => {
    const event = await confirmedEvent();
    const handler = new OrderDocumentHandler(db);
    await db.query("ALTER TABLE order_documents ADD CONSTRAINT order_documents_test_reject_insert CHECK (false)");
    try {
      await assert.rejects(
        () => handler.handle(event),
        (error) => {
          assert.ok(error instanceof QueryFailedError);
          assert.equal(error.driverError.code, "23514");
          assert.equal(error.driverError.constraint, "order_documents_test_reject_insert");
          return true;
        },
      );
      assert.deepEqual(await readEffects(), emptyEffects);
    } finally {
      await db.query("ALTER TABLE order_documents DROP CONSTRAINT order_documents_test_reject_insert");
    }

    await handler.handle(event);
    await assertProcessed(event);
  });

  test("Invalid payloads and unsupported event types create no rows", async () => {
    const event = await confirmedEvent();
    const handler = new OrderDocumentHandler(db);
    const invalidPayloads = [
      null,
      { orderId: event.orderId },
      { orderId: randomUUID(), amount },
      ...[0, "0.00", "-1.00", "01.00", "100.5", "100000000.00"].map((amount) => ({
        orderId: event.orderId,
        amount,
      })),
    ];

    for (const payload of invalidPayloads) {
      await assert.rejects(() => handler.handle({ ...event, payload }), /Invalid order\.confirmed payload/);
      assert.deepEqual(await readEffects(), emptyEffects);
    }
    await assert.rejects(
      () => handler.handle({ ...event, eventType: "order.cancelled" }),
      /Unsupported event type: order\.cancelled/,
    );
    assert.deepEqual(await readEffects(), emptyEffects);
  });

  test("Relay redelivery after a lost acknowledgement preserves one document and inbox row", async () => {
    const event = await confirmedEvent();
    const handler = new OrderDocumentHandler(db);
    const handledIds: string[] = [];
    const lostAcknowledgement = new Error("Simulated lost acknowledgement");
    const publisher: EventPublisher = {
      async publish(delivered) {
        await handler.handle(delivered);
        handledIds.push(delivered.id);
        if (handledIds.length === 1) throw lostAcknowledgement;
      },
    };

    const relay = new OutboxRelay(db, publisher);
    await assert.rejects(() => relay.runOnce(), (error) => error === lostAcknowledgement);
    assert.deepEqual(handledIds, [event.id]);
    assert.equal(await publishedAt(event.id), null);
    const original = await assertProcessed(event);

    await new OutboxRelay(db, publisher).runOnce();
    assert.deepEqual(handledIds, [event.id, event.id]);
    assert.deepEqual(await readEffects(), original);
    assert.ok((await publishedAt(event.id)) instanceof Date);
  });
});
