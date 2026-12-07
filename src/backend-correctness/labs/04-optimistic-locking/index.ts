import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import type { DataSource } from "typeorm";
import type { OrderService, SavedOrder } from "../../services/order.service";
import { readOrder, withOrder } from "../../helpers/order-fixtures";

export async function runOrderLab(db: DataSource, service: OrderService) {
  await db.query(`CREATE TABLE IF NOT EXISTS orders (
    id uuid PRIMARY KEY,
    amount integer NOT NULL,
    version integer NOT NULL
  )`);

  await withOrder(db, async (id) => {
    const expected = { id, amount: 120, version: 2 };
    const saved = await service.saveOrder(id, 1, 120);
    assert.deepEqual(saved, expected, "Current version should save");
    assert.deepEqual(
      await readOrder(db, id),
      expected,
      "The new version should be stored",
    );

    const stale = await service.saveOrder(id, 1, 140);
    assert.equal(stale, null, "Stale version should return null");
    assert.deepEqual(
      await readOrder(db, id),
      expected,
      "A stale save should leave the order unchanged",
    );

    await checkConcurrentSaves(db, service, expected);

    const missingId = randomUUID();
    assert.equal(
      await service.saveOrder(missingId, 1, 200),
      null,
      "Missing order should return null",
    );
    assert.equal(
      await readOrder(db, missingId),
      null,
      "Saving a missing order should not insert a row",
    );
  });
  console.log(
    "Order saves: current version saved; stale version and missing order rejected.",
  );
}

async function checkConcurrentSaves(
  db: DataSource,
  service: OrderService,
  order: SavedOrder,
) {
  const { id } = order;
  // Wait for both reads before either client writes.
  const [firstRead, secondRead] = await Promise.all([
    readOrder(db, id),
    readOrder(db, id),
  ]);
  assert.deepEqual(
    firstRead,
    order,
    "First client should read the current version",
  );
  assert.deepEqual(
    secondRead,
    order,
    "Second client should read the same version",
  );

  const attempts = await Promise.allSettled([
    service.saveOrder(id, firstRead.version, 170),
    service.saveOrder(id, secondRead.version, 190),
  ]);

  const [first, second] = attempts.map((attempt) => {
    if (attempt.status === "rejected") throw attempt.reason;
    return attempt.value;
  });
  const saved = [first, second].filter((result) => result !== null);
  assert.equal(saved.length, 1, "Exactly one concurrent save should win");

  const winner = {
    id,
    amount: first === null ? 190 : 170,
    version: order.version + 1,
  };
  assert.deepEqual(
    saved[0],
    winner,
    "The returned row should match the winning save",
  );
  assert.deepEqual(
    await readOrder(db, id),
    winner,
    "The winning save should be stored",
  );
  console.log(
    `Concurrent saves: one winner, amount ${winner.amount}, version ${winner.version}.`,
  );
}
