import "reflect-metadata";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { test } from "node:test";
import { NestFactory } from "@nestjs/core";
import { NodeAdapter, type NestNodeApplication } from "@nestjs/platform-node";
import { PostgreSqlContainer } from "@testcontainers/postgresql";
import { DataSource } from "typeorm";

test(
  "Order HTTP routes enforce idempotency, transitions, and validation",
  { timeout: 120_000 },
  async () => {
    const previousDatabaseUrl = process.env.DATABASE_URL;
    const container = await new PostgreSqlContainer(
      "postgres:16-alpine",
    ).start();

    try {
      process.env.DATABASE_URL = container.getConnectionUri();
      const { AppModule } = await import("../app.module.js");
      const app = await NestFactory.create<NestNodeApplication>(
        AppModule,
        new NodeAdapter(),
        {
          abortOnError: false,
          logger: false,
        },
      );

      try {
        const db = app.get(DataSource);
        for (const file of ["1-create-platform-orders.table.sql", "2-create-outbox.table.sql", "4-add-outbox-traceparent.sql"]) {
          const migrationPath = resolve(process.cwd(), "src/migrations", file);
          await db.query(await readFile(migrationPath, "utf8"));
        }
        await app.listen(0, "127.0.0.1");
        const baseUrl = await app.getUrl();

        async function post(
          path: string,
          body?: { idempotencyKey: string; amount: string },
        ) {
          const response = await fetch(`${baseUrl}${path}`, {
            method: "POST",
            headers: body && { "Content-Type": "application/json" },
            body: body && JSON.stringify(body),
          });
          return { status: response.status, body: await response.json() };
        }

        const orderRequest = { idempotencyKey: randomUUID(), amount: "100.50" };
        const created = await post("/orders", orderRequest);
        assert.equal(created.status, 201);
        assert.ok(
          created.body !== null &&
            typeof created.body === "object" &&
            "id" in created.body,
        );
        const orderId = created.body.id;
        assert.ok(typeof orderId === "string" && orderId.length > 0);
        const pendingOrder = {
          ...orderRequest,
          id: orderId,
          status: "pending",
          version: 1,
        };
        assert.deepEqual(created.body, pendingOrder);

        const replayed = await post("/orders", orderRequest);
        assert.equal(replayed.status, 201);
        assert.deepEqual(replayed.body, pendingOrder);

        const conflict = await post("/orders", {
          ...orderRequest,
          amount: "200.00",
        });
        assert.equal(conflict.status, 409);

        const orderPath = `/orders/${orderId}`;
        const confirmedOrder = {
          ...pendingOrder,
          status: "confirmed",
          version: 2,
        };
        const confirmed = await post(`${orderPath}/confirm`);
        assert.equal(confirmed.status, 200);
        assert.deepEqual(confirmed.body, confirmedOrder);

        const replayAfterConfirm = await post("/orders", orderRequest);

        assert.equal(replayAfterConfirm.status, 201);
        assert.deepEqual(replayAfterConfirm.body, confirmedOrder);

        const reconfirmed = await post(`${orderPath}/confirm`);
        assert.equal(reconfirmed.status, 200);
        assert.deepEqual(reconfirmed.body, confirmedOrder);
        assert.equal((await post(`${orderPath}/cancel`)).status, 409);

        assert.equal(
          (
            await post("/orders", {
              idempotencyKey: randomUUID(),
              amount: "100",
            })
          ).status,
          400,
        );
        assert.equal(
          (
            await post("/orders", {
              idempotencyKey: "invalid",
              amount: "100.50",
            })
          ).status,
          400,
        );
        assert.equal((await post("/orders/invalid/confirm")).status, 400);
        assert.equal((await post("/orders/invalid/cancel")).status, 400);

        const ping = await fetch(`${baseUrl}/lab/ping`);
        assert.equal(ping.status, 200);
        assert.deepEqual(await ping.json(), { ok: true });
      } finally {
        await app.close();
      }
    } finally {
      if (previousDatabaseUrl === undefined) {
        delete process.env.DATABASE_URL;
      } else {
        process.env.DATABASE_URL = previousDatabaseUrl;
      }
      await container.stop();
    }
  },
);
