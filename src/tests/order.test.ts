import "reflect-metadata";

import { test } from "node:test";
import assert from "node:assert/strict";
import { PostgreSqlContainer } from "@testcontainers/postgresql";
import { DataSource, QueryFailedError } from "typeorm";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { PlatformOrderService } from "../app/platform-order.service";
import { PlatformOrder } from "../app/platform-order";
import { BadRequestException, ConflictException } from "@nestjs/common";

test("Створення замовлення", { timeout: 120_000 }, async (t) => {
  const container = await new PostgreSqlContainer("postgres:16-alpine").start();

  try {
    const db = new DataSource({
      type: "postgres",
      url: container.getConnectionUri(),
      entities: [PlatformOrder],
    });

    try {
      await db.initialize();
      const service = new PlatformOrderService(db.getRepository(PlatformOrder));

      const orderId = randomUUID();
      const secondOrderId = randomUUID();
      const entityKey = randomUUID();
      const key = randomUUID();

      for (const file of ["1-create-platform-orders.table.sql", "2-create-outbox.table.sql", "4-add-outbox-traceparent.sql"]) {
        const migrationPath = resolve(process.cwd(), "src/migrations", file);
        await db.query(await readFile(migrationPath, "utf8"));
      }

      const outboxEventsFor = (id: string) => db.query<{
        id: string;
        event_type: string;
        payload: { orderId: string; amount: string };
        created_at: Date;
        published_at: Date | null;
      }[]>(
        `SELECT id, event_type, payload, created_at, published_at
         FROM outbox WHERE order_id = $1`,
        [id],
      );

      await t.test("An outbox insert failure rolls back confirmation", async () => {
        const created = await service.createOrder(randomUUID(), "100.50");
        await db.query("ALTER TABLE outbox ADD CONSTRAINT outbox_test_reject_insert CHECK (false)");
        try {
          await assert.rejects(
            () => service.transitionOrder(created.id, "confirmed"),
            (error) => {
              assert.ok(error instanceof QueryFailedError);
              assert.equal(error.driverError.code, "23514");
              assert.equal(error.driverError.constraint, "outbox_test_reject_insert");
              return true;
            },
          );

          const stored = await db.getRepository(PlatformOrder).findOneByOrFail({ id: created.id });
          assert.equal(stored.status, "pending");
          assert.equal(stored.version, 1);
          assert.deepEqual(await outboxEventsFor(created.id), []);
        } finally {
          await db.query("ALTER TABLE outbox DROP CONSTRAINT outbox_test_reject_insert");
        }
      });

      await t.test("The database rejects a zero order amount", async () => {
        const id = randomUUID();
        const idempotencyKey = randomUUID();

        await assert.rejects(
          () => db.query(
            `INSERT INTO platform_orders (id, idempotency_key, amount)
             VALUES ($1, $2, $3)`,
            [id, idempotencyKey, "0.00"],
          ),
          (error) => {
            assert.ok(error instanceof QueryFailedError);
            assert.equal(error.driverError.code, "23514");
            assert.equal(error.driverError.constraint, "platform_orders_amount_positive");
            return true;
          },
        );

        const rows = await db.query(
          "SELECT id FROM platform_orders WHERE idempotency_key = $1",
          [idempotencyKey],
        );
        assert.deepEqual(rows, []);
      });

      const [insert1] = await db.query(
        `
  INSERT INTO platform_orders (id, idempotency_key, amount)
  VALUES ($1, $2, 100.00)
  RETURNING id
`,
        [orderId, key],
      );

      assert.deepEqual(insert1, { id: orderId });

      await assert.rejects(
        async () =>
          await db.query(
            `
  INSERT INTO platform_orders (id, idempotency_key, amount)
  VALUES ($1, $2, 200.00)
`,
            [secondOrderId, key],
          ),
        (error) => {
          if (
            error instanceof QueryFailedError &&
            error.driverError.code === "23505" &&
            error.driverError.constraint ===
              "platform_orders_idempotency_key_key"
          ) {
            console.log("Expected error occurred:", error.message);
            return true;
          }
        },
      );

      const order = await db.query(
        `SELECT * FROM platform_orders WHERE idempotency_key = $1`,
        [key],
      );

      assert.deepEqual(order, [
        {
          id: orderId,
          idempotency_key: key,
          amount: "100.00",
          status: "pending",
          version: 1,
        },
      ]);

      const createOrder1 = await service.createOrder(entityKey, "100.00");

      assert.deepEqual(createOrder1, {
        id: createOrder1.id,
        idempotencyKey: entityKey,
        amount: "100.00",
        status: "pending",
        version: 1,
      });

      const createOrder2 = await service.createOrder(entityKey, "100.00");

      assert.equal(createOrder2.id, createOrder1.id);
      assert.equal(createOrder2.status, createOrder1.status);
      console.log(typeof createOrder2.amount, createOrder2.amount);

      const fractionalKey = randomUUID();
      const first = await service.createOrder(fractionalKey, "100.50");

      const fromRepository = await db
        .getRepository(PlatformOrder)
        .findOneByOrFail({ idempotencyKey: fractionalKey });

      const [fromSql] = await db.query(
        `SELECT amount FROM platform_orders WHERE idempotency_key = $1`,
        [fractionalKey],
      );

      console.log({
        requested: "100.50",
        fromRepository: fromRepository.amount,
        repositoryType: typeof fromRepository.amount,
        fromSql: fromSql.amount,
        sqlType: typeof fromSql.amount,
      });

      const repeated = await service.createOrder(fractionalKey, "100.50");

      console.log({
        firstAmount: first.amount,
        repeatedAmount: repeated.amount,
        repeatedType: typeof repeated.amount,
      });

      assert.equal(repeated.id, first.id);
      assert.equal(repeated.amount, "100.50");

      for (const amount of ["0.01", "99999999.99"]) {
        const accepted = await service.createOrder(randomUUID(), amount);
        assert.equal(accepted.amount, amount);
      }

      for (const amount of ["100", "0.00", "100.5", "01.00", "100000000.00"]) {
        const rejectedKey = randomUUID();
        await assert.rejects(
          () => service.createOrder(rejectedKey, amount),
          BadRequestException,
          `Expected BadRequestException for ${JSON.stringify(amount)}`,
        );
        const rows = await db.query(
          "SELECT id FROM platform_orders WHERE idempotency_key = $1",
          [rejectedKey],
        );
        assert.deepEqual(
          rows,
          [],
          `Expected no order for ${JSON.stringify(amount)}`,
        );
      }

      await t.test("20 concurrent requests return the same order", async () => {
        const concurrentKey = randomUUID();
        const results = await Promise.allSettled(
          Array.from({ length: 20 }, () =>
            service.createOrder(concurrentKey, "100.00"),
          ),
        );

        const fulfilled = results.filter((result) => result.status === "fulfilled");
        assert.equal(fulfilled.length, 20, "All requests should succeed");
        const ids = new Set(fulfilled.map(({ value }) => value.id));
        assert.equal(ids.size, 1, "All requests should return the same order ID");

        const rows = await db.query(
          "SELECT id FROM platform_orders WHERE idempotency_key = $1",
          [concurrentKey],
        );
        assert.deepEqual(rows, [{ id: fulfilled[0].value.id }]);
      });

      await t.test("Same key with a different amount returns a conflict", async () => {
        await assert.rejects(
          () => service.createOrder(entityKey, "200.00"),
          ConflictException,
        );
      });

      await t.test("Concurrent requests with different amounts resolve against the stored order", async () => {
        const idempotencyKey = randomUUID();
        const amounts = ["100.00", "200.00"];
        const requestedAmounts = Array.from({ length: 10 }, () => amounts).flat();
        const results = await Promise.allSettled(
          requestedAmounts.map((amount) => service.createOrder(idempotencyKey, amount)),
        );

        const rows = await db.query<Pick<PlatformOrder, "id" | "amount">[]>(
          "SELECT id, amount FROM platform_orders WHERE idempotency_key = $1",
          [idempotencyKey],
        );
        assert.equal(rows.length, 1, "Exactly one order should be stored");
        const [stored] = rows;
        assert.ok(amounts.includes(stored.amount), "The stored amount should match one of the requests");

        for (const [index, result] of results.entries()) {
          const requestedAmount = requestedAmounts[index];
          if (requestedAmount === stored.amount) {
            assert.ok(result.status === "fulfilled", `Request ${index} for ${requestedAmount} should succeed`);
            assert.equal(result.value.id, stored.id);
          } else {
            assert.ok(result.status === "rejected", `Request ${index} for ${requestedAmount} should be rejected`);
            assert.ok(result.reason instanceof ConflictException);
            assert.ok(!(result.reason instanceof QueryFailedError));
          }
        }

        console.log(`Concurrent amounts: stored ${stored.amount}, 10 fulfilled, 10 conflicts.`);
      });

      await t.test("Confirming an order twice only increments the version once", async () => {
        const created = await service.createOrder(randomUUID(), "100.00");
        assert.equal(created.status, "pending");
        assert.equal(created.version, 1);

        const expected = { ...created, status: "confirmed", version: 2 };
        const confirmed = await service.transitionOrder(created.id, "confirmed");
        assert.deepEqual(confirmed, expected);

        const events = await outboxEventsFor(created.id);
        assert.equal(events.length, 1);
        const [event] = events;
        assert.ok(event.id);
        assert.equal(event.event_type, "order.confirmed");
        assert.deepEqual(event.payload, { orderId: created.id, amount: created.amount });
        assert.ok(event.created_at instanceof Date);
        assert.equal(event.published_at, null);

        const repeated = await service.transitionOrder(created.id, "confirmed");
        assert.deepEqual(repeated, expected);
        assert.deepEqual(await outboxEventsFor(created.id), events);

        await assert.rejects(
          () => service.transitionOrder(created.id, "cancelled"),
          ConflictException,
        );
        const stored = await db.getRepository(PlatformOrder).findOneByOrFail({ id: created.id });
        assert.equal(stored.status, "confirmed");
        assert.equal(stored.version, 2);
      });

      await t.test("Concurrent transitions preserve one terminal state", async () => {
        const created = await service.createOrder(randomUUID(), "100.00");
        assert.equal(created.status, "pending");
        assert.equal(created.version, 1);

        const requestsPerTarget = 10;
        const targets = ["confirmed", "cancelled"] as const;
        const requestedStates = Array.from({ length: requestsPerTarget }, () => targets).flat();
        const results = await Promise.allSettled(
          requestedStates.map((target) => service.transitionOrder(created.id, target)),
        );

        const stored = await db.getRepository(PlatformOrder).findOneByOrFail({ id: created.id });
        assert.ok(stored.status === "confirmed" || stored.status === "cancelled");
        assert.equal(stored.version, 2);

        for (const [index, result] of results.entries()) {
          const target = requestedStates[index];
          if (target === stored.status) {
            assert.ok(result.status === "fulfilled", `Request ${index} for ${target} should succeed`);
            assert.equal(result.value.id, stored.id);
            assert.equal(result.value.status, stored.status);
            assert.equal(result.value.version, 2);
          } else {
            assert.ok(result.status === "rejected", `Request ${index} for ${target} should be rejected`);
            assert.ok(result.reason instanceof ConflictException);
          }
        }

        console.log(`Concurrent transitions: ${stored.status} v${stored.version}, ${requestsPerTarget} fulfilled, ${requestsPerTarget} conflicts.`);
      });

      await t.test("20 concurrent confirmations create exactly one outbox event", async () => {
        const order = await service.createOrder(randomUUID(), "100.50");
        const attempts = await Promise.allSettled(
          Array.from({ length: 20 }, () => service.transitionOrder(order.id, "confirmed")),
        );
        const expected = { ...order, status: "confirmed", version: 2 };
        for (const attempt of attempts) {
          if (attempt.status === "rejected") throw attempt.reason;
          assert.deepEqual(attempt.value, expected);
        }

        const stored = await db.getRepository(PlatformOrder).findOneByOrFail({ id: order.id });
        assert.deepEqual({ ...stored }, expected);
        const events = await outboxEventsFor(order.id);
        assert.equal(events.length, 1);
        assert.equal(events[0].event_type, "order.confirmed");
        assert.deepEqual(events[0].payload, { orderId: order.id, amount: order.amount });
      });

      await t.test("Cancelling a pending order creates no outbox event", async () => {
        const order = await service.createOrder(randomUUID(), "100.50");
        const cancelled = await service.transitionOrder(order.id, "cancelled");
        const expected = { ...order, status: "cancelled", version: 2 };
        assert.deepEqual(cancelled, expected);
        const stored = await db.getRepository(PlatformOrder).findOneByOrFail({ id: order.id });
        assert.deepEqual({ ...stored }, expected);
        assert.deepEqual(await outboxEventsFor(order.id), []);
      });
    } finally {
      if (db.isInitialized) {
        await db.destroy();
        console.log("Cleanup: пул TypeORM закрито");
      }
    }
  } finally {
    await container.stop();
    console.log("Cleanup: контейнер PostgreSQL зупинено");
  }
});
