import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import type { DataSource, Repository } from "typeorm";
import { Wallet } from "../services/wallet.service";

export async function withWallets(
  db: DataSource,
  balances: number[],
  run: (wallets: Repository<Wallet>, ids: string[]) => Promise<void>,
) {
  const wallets = db.getRepository(Wallet);
  await wallets.query(`CREATE TABLE IF NOT EXISTS wallet (
    id uuid PRIMARY KEY,
    balance integer NOT NULL
  )`);

  const fixtures = balances.map((balance) => ({ id: randomUUID(), balance }));
  const ids = fixtures.map(({ id }) => id);
  await wallets.insert(fixtures);
  try {
    await run(wallets, ids);
  } finally {
    await wallets.delete(ids);
  }
}

export async function balanceOf(wallets: Repository<Wallet>, id: string) {
  return (await wallets.findOneByOrFail({ id })).balance;
}

export async function expectOneRejection(attempts: Promise<void>[], message: string) {
  const outcomes = await Promise.allSettled(attempts);
  const rejected = outcomes.filter((outcome) => outcome.status === "rejected");
  assert.equal(rejected.length, 1, "Exactly one operation should be rejected");
  const { reason } = rejected[0];
  assert.ok(reason instanceof Error, "The operation should reject with an Error");
  assert.equal(reason.message, message, "Unexpected rejection reason");
}
