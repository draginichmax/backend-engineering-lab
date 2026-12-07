import { test } from "node:test";
import assert from "node:assert/strict";
import { PostgreSqlContainer } from "@testcontainers/postgresql";
import { DataSource } from "typeorm";

test(
  "Застаріла версія не перезаписує замовлення",
  { timeout: 120_000 },
  async () => {
    const container = await new PostgreSqlContainer(
      "postgres:16-alpine",
    ).start();

    try {
      const db = new DataSource({
        type: "postgres",
        url: container.getConnectionUri(),
      });

      try {
        await db.initialize();
        await db.query(`
  CREATE TABLE orders (
    id integer PRIMARY KEY,
    amount integer NOT NULL,
    version integer NOT NULL
  )
`);

        await db.query(`
  INSERT INTO orders (id, amount, version)
  VALUES (1, 100, 1)
`);

        const saveSql = `
  UPDATE orders
  SET amount = $3,
      version = version + 1
  WHERE id = $1 AND version = $2
  RETURNING id, amount, version
`;

        const [savedRows] = await db.query(saveSql, [1, 1, 120]);
        assert.deepEqual(savedRows, [{ id: 1, amount: 120, version: 2 }]);

        const [staleRows] = await db.query(saveSql, [1, 1, 140]);
        assert.deepEqual(staleRows, []);

        const stored = await db.query(
          `SELECT * FROM orders WHERE id = $1`,
          [1],
        );

        assert.deepEqual(stored, [{ id: 1, amount: 120, version: 2 }]);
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
  },
);
