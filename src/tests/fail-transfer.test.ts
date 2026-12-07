import { test } from "node:test";
import assert from "node:assert/strict";
import { PostgreSqlContainer } from "@testcontainers/postgresql";
import { DataSource, QueryFailedError } from "typeorm";

test(
  "Відкат транзакції відновлює обидва баланси при помилці",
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

      await db.initialize();
      try {
        await db.query(`
  CREATE TABLE accounts (
    id integer PRIMARY KEY,
    balance integer NOT NULL CHECK (balance >= 0)
  )
`);

        await db.query(`
  INSERT INTO accounts (id, balance)
  VALUES (1, 1000), (2, 500)
`);

        await assert.rejects(
          async () =>
            await db.transaction(async (session) => {
              await session.query(`
  UPDATE accounts
  SET balance = balance - 100
  WHERE id = 1
`);

              await session.query(`SELECT 1 / 0`);

              await session.query(`
  UPDATE accounts
  SET balance = balance + 100
  WHERE id = 2
`);
            }),
          (error) => {
            if (
              error instanceof QueryFailedError &&
              error.driverError.code === "22012"
            ) {
              console.log("Expected error occurred:", error.message);
              return true; // This means the error is expected
            }
          },
        );

        const [account1, account2] = await db.query(
          `SELECT * FROM accounts WHERE id IN (1, 2) ORDER BY id`,
        );

        console.log("Account 1:", account1);
        console.log("Account 2:", account2);
        assert.deepEqual(account1, { id: 1, balance: 1000 });
        assert.deepEqual(account2, { id: 2, balance: 500 });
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
