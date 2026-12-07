import assert from "node:assert/strict";
import type { DataSource, QueryRunner } from "typeorm";
import { SAVE_ORDER_SQL, type SavedOrder } from "../../services/order.service";
import { withOrder } from "../../helpers/order-fixtures";

type Isolation = "READ COMMITTED" | "REPEATABLE READ";
type Snapshot = Pick<SavedOrder, "amount" | "version">;

const selectSnapshot = "SELECT amount, version FROM orders WHERE id = $1";

export async function runIsolationLab(db: DataSource) {
  await checkReads(db, "READ COMMITTED", 200);
  await checkReads(db, "REPEATABLE READ", 100);
}

async function checkReads(
  db: DataSource,
  isolation: Isolation,
  expectedAfterCommit: number,
) {
  await withSessions(db, async (id, a, b) => {
    await a.startTransaction("READ COMMITTED");
    await a.query("UPDATE orders SET amount = 200 WHERE id = $1", [id]);

    await beginReading(b, isolation);
    const beforeCommit = await readAmount(b, id);
    assert.equal(beforeCommit, 100, "B should read 100 before A commits");
    await a.commitTransaction();

    const afterCommit = await readAmount(b, id);
    assert.equal(
      afterCommit,
      expectedAfterCommit,
      `B's second read at ${isolation}`,
    );
    await b.commitTransaction();

    await beginReading(b, isolation);
    const newTransaction = await readAmount(b, id);
    assert.equal(
      newTransaction,
      200,
      "B's new transaction should see the committed amount",
    );
    await b.commitTransaction();

    console.log(
      `B reads (${isolation}): before A's commit ${beforeCommit}; after ${afterCommit}; new transaction ${newTransaction}.`,
    );
  });
}

export async function runWriteConflictScenario(
  db: DataSource,
  isolation: Isolation,
) {
  await withSessions(db, async (id, a, b) => {
    await beginReading(b, isolation);
    const [snapshot]: Snapshot[] = await b.query(selectSnapshot, [id]);
    assert.deepEqual(
      snapshot,
      { amount: 100, version: 1 },
      "B should read version 1",
    );

    await a.startTransaction("READ COMMITTED");
    await a.query(
      "UPDATE orders SET amount = 200, version = version + 1 WHERE id = $1",
      [id],
    );
    await a.commitTransaction();

    const save = () =>
      b.query(SAVE_ORDER_SQL, [id, snapshot.version, 300], true);
    if (isolation === "READ COMMITTED") {
      const result = await save();
      assert.equal(result.affected, 0, "Stale version should update zero rows");
      assert.equal(result.records.length, 0, "RETURNING should be empty");
      await b.commitTransaction();
      console.log("B write (READ COMMITTED): zero rows updated.");
    } else {
      await assert.rejects(save, { code: "40001" });
      await b.rollbackTransaction();
      console.log("B write (REPEATABLE READ): 40001; transaction rolled back.");
    }

    const [stored]: Snapshot[] = await a.query(selectSnapshot, [id]);
    assert.deepEqual(
      stored,
      { amount: 200, version: 2 },
      "The order should retain A's update",
    );
  });
}

async function beginReading(session: QueryRunner, isolation: Isolation) {
  await session.startTransaction(isolation);
  await session.query("SET LOCAL statement_timeout = '2s'");
}

async function readAmount(session: QueryRunner, id: string) {
  const [row]: { amount: number }[] = await session.query(
    "SELECT amount FROM orders WHERE id = $1",
    [id],
  );
  return row?.amount;
}

async function withSessions(
  db: DataSource,
  run: (id: string, a: QueryRunner, b: QueryRunner) => Promise<void>,
) {
  await withOrder(db, async (id) => {
    const a = db.createQueryRunner();
    const b = db.createQueryRunner();
    try {
      await a.connect();
      await b.connect();
      await run(id, a, b);
    } finally {
      const closed = await Promise.allSettled([close(a), close(b)]);
      for (const result of closed) {
        if (result.status === "rejected") throw result.reason;
      }
    }
  });
}

async function close(session: QueryRunner) {
  try {
    if (session.isTransactionActive) await session.rollbackTransaction();
  } finally {
    await session.release();
  }
}
