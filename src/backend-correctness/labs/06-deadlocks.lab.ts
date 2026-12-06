import assert from "node:assert/strict";
import type { DataSource, QueryRunner } from "typeorm";

export async function runDeadlockLab(dataSource: DataSource) {
  await dataSource.query(`
    CREATE TABLE IF NOT EXISTS lab_doctors (
      id integer PRIMARY KEY,
      on_call boolean NOT NULL
    )
  `);
  await dataSource.query(`
    INSERT INTO lab_doctors (id, on_call) VALUES (1, true), (2, true)
    ON CONFLICT (id) DO NOTHING
  `);

  const sessionA = dataSource.createQueryRunner();
  const sessionB = dataSource.createQueryRunner();
  try {
    await sessionA.connect();
    await sessionB.connect();

    await sessionA.startTransaction("READ COMMITTED");
    await sessionB.startTransaction("READ COMMITTED");
    await sessionA.query("UPDATE lab_doctors SET on_call = false WHERE id = 1");
    await sessionB.query("UPDATE lab_doctors SET on_call = false WHERE id = 2");
    console.log("A holds row 1; B holds row 2.");

    const deadlockResults = await Promise.allSettled([
      updateSecondRow(sessionA, "A", 2),
      updateSecondRow(sessionB, "B", 1),
    ]);
    const committed = deadlockResults.filter(
      (result) => result.status === "fulfilled",
    );
    const failed = deadlockResults.filter(
      (result) => result.status === "rejected",
    );

    assert.equal(committed.length, 1, "Expected exactly one commit");
    assert.equal(failed.length, 1, "Expected exactly one failure");

    for (const result of failed) {
      assert.equal(
        result.reason?.driverError?.code ?? result.reason?.code,
        "40P01",
      );
    }
    console.log("Deadlock verified: one COMMIT and one 40P01.");

    console.log("Both sessions now update rows in order: 1, then 2.");
    const inOrderResults = await Promise.allSettled([
      updateInOrder(sessionA, "A"),
      updateInOrder(sessionB, "B"),
    ]);

    for (const result of inOrderResults) {
      if (result.status === "rejected") {
        throw result.reason;
      }
    }

    console.log("Consistent lock order verified: both transactions committed.");
  } finally {
    const results = await Promise.allSettled([
      releaseSession(sessionA),
      releaseSession(sessionB),
    ]);
    for (const result of results) {
      if (result.status === "rejected") throw result.reason;
    }
  }
}

async function updateSecondRow(
  session: QueryRunner,
  name: string,
  secondId: number,
) {
  try {
    console.log(`${name}: trying to update row ${secondId}`);
    await session.query("UPDATE lab_doctors SET on_call = true WHERE id = $1", [
      secondId,
    ]);
    await session.commitTransaction();
  } catch (error) {
    if (session.isTransactionActive) await session.rollbackTransaction();
    throw error;
  }
}

async function updateInOrder(session: QueryRunner, name: string) {
  try {
    await session.startTransaction("READ COMMITTED");

    console.log(`${name}: trying to update row 1`);
    const first = await session.query(
      "UPDATE lab_doctors SET on_call = false WHERE id = 1",
      undefined,
      true,
    );
    assert.equal(first.affected, 1, `${name} should update row 1`);
    console.log(`${name}: UPDATE row 1 completed`);

    console.log(`${name}: trying to update row 2`);
    const second = await session.query(
      "UPDATE lab_doctors SET on_call = false WHERE id = 2",
      undefined,
      true,
    );
    assert.equal(second.affected, 1, `${name} should update row 2`);
    console.log(`${name}: UPDATE row 2 completed`);

    await session.commitTransaction();
  } catch (error) {
    if (session.isTransactionActive) await session.rollbackTransaction();
    throw error;
  }
}

async function releaseSession(session: QueryRunner) {
  try {
    if (session.isTransactionActive) await session.rollbackTransaction();
  } finally {
    await session.release();
  }
}
