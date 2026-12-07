import assert from "node:assert/strict";
import type { DataSource } from "typeorm";
import {
  increaseOrderAmountWithRetry,
  SAVE_ORDER_SQL,
  type OrderIncreaseRead,
  type SavedOrder,
} from "../../services/order.service";
import { readOrder, withOrder } from "../../helpers/order-fixtures";

export async function runOrderRetryLab(db: DataSource) {
  await withOrder(db, async (id) => {
    const reads: OrderIncreaseRead[] = [];
    const saved = await increaseWithConflict(db, id, 3, reads);
    assert.deepEqual(
      reads,
      [
        { attempt: 1, amount: 100, version: 1, nextAmount: 150 },
        { attempt: 2, amount: 200, version: 2, nextAmount: 250 },
      ],
      "Retry should reread and recalculate",
    );
    assert.deepEqual(
      saved,
      { id, amount: 250, version: 3 },
      "Retry should save the recalculated amount",
    );
    assert.deepEqual(
      await readOrder(db, id),
      saved,
      "The recalculated amount should be stored",
    );
    console.log(
      "Transaction retry: 150 failed with 40001; the next attempt saved 250 at version 3.",
    );
  });

  await withOrder(db, async (id) => {
    const reads: OrderIncreaseRead[] = [];
    await assert.rejects(increaseWithConflict(db, id, 1, reads), {
      code: "40001",
    });
    assert.equal(
      reads.length,
      1,
      "An attempt limit of 1 should prevent retries",
    );
    assert.deepEqual(
      await readOrder(db, id),
      { id, amount: 200, version: 2 },
      "A's update should remain",
    );
    console.log("Attempt limit: 40001 propagated after one attempt.");
  });

  await withOrder(db, async (id) => {
    let attempts = 0;
    const save = increaseOrderAmountWithRetry(
      db,
      id,
      2_147_483_647,
      3,
      async () => {
        attempts += 1;
      },
    );
    await assert.rejects(save, { code: "22003" });
    assert.equal(attempts, 1, "Integer overflow should not be retried");
    assert.deepEqual(
      await readOrder(db, id),
      { id, amount: 100, version: 1 },
      "Overflow should leave the order unchanged",
    );
    console.log("Other SQL errors: 22003 propagated without a retry.");
  });
}

function increaseWithConflict(
  db: DataSource,
  id: string,
  limit: number,
  reads: OrderIncreaseRead[],
) {
  return increaseOrderAmountWithRetry(db, id, 50, limit, async (read) => {
    reads.push(read);
    if (read.attempt !== 1) return;

    // A commits while B still holds its first snapshot.
    const updated = await db.transaction("READ COMMITTED", async (sessionA) => {
      const [rows] = await sessionA.query<[SavedOrder[], number]>(
        SAVE_ORDER_SQL,
        [id, 1, 200],
      );
      return rows[0];
    });
    assert.deepEqual(
      updated,
      { id, amount: 200, version: 2 },
      "A should commit version 2",
    );
  });
}
