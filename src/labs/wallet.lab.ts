import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import type { DataSource, FindOptionsWhere, Repository } from "typeorm";
import { MAX_WALLET_BALANCE, Wallet, WalletService } from "../services/wallet.service";

export async function runWalletLab(db: DataSource, service: WalletService) {
  const wallets = db.getRepository(Wallet);
  await wallets.query(`CREATE TABLE IF NOT EXISTS wallet (
    id uuid PRIMARY KEY,
    balance integer NOT NULL
  )`);

  const fixture = (balance: number) => ({ id: randomUUID(), balance });
  const sequential = fixture(100);
  const concurrent = fixture(100);
  const atomic = fixture(1000);
  const source = fixture(1000);
  const destination = fixture(500);
  const rollbackSource = fixture(1000);
  const fullDestination = fixture(MAX_WALLET_BALANCE);
  const fixtures = [sequential, concurrent, atomic, source, destination, rollbackSource, fullDestination];

  await wallets.insert(fixtures);
  try {
    await service.withdrawUnsafe(sequential.id, 80);
    await assert.rejects(service.withdrawUnsafe(sequential.id, 70), { message: "Insufficient funds" });
    assert.equal(await balanceOf(wallets, sequential.id), 20, "Sequential withdrawals should leave 20");
    console.log("Sequential withdrawals: 80 debited, 70 rejected, balance 20.");

    await checkLostUpdate(wallets, concurrent.id);

    await expectOneRejection([
      service.withdraw(atomic.id, 700),
      service.withdraw(atomic.id, 700),
    ], "Insufficient funds or wallet not found");
    assert.equal(await balanceOf(wallets, atomic.id), 300, "Atomic withdrawals should leave 300");
    console.log("Atomic withdrawals: one succeeded, one rejected, balance 300.");

    await expectOneRejection([
      service.transfer(source.id, destination.id, 700),
      service.transfer(source.id, destination.id, 700),
    ], "Insufficient funds");
    await expectBalances(wallets, source.id, destination.id, [300, 1200], 1500);
    console.log("Concurrent transfers: one succeeded; balances 300 and 1200, total 1500.");

    // The destination overflows after the debit has run.
    await assert.rejects(service.transfer(rollbackSource.id, fullDestination.id, 700), { code: "22003" });
    const originalBalances = [rollbackSource.balance, fullDestination.balance];
    await expectBalances(
      wallets, rollbackSource.id, fullDestination.id, originalBalances,
      rollbackSource.balance + fullDestination.balance,
    );
    console.log("Transfer rollback: integer overflow left both balances unchanged.");
  } finally {
    await wallets.delete(fixtures.map(({ id }) => id));
  }
}

async function checkLostUpdate(wallets: Repository<Wallet>, id: string) {
  const bothReads = Promise.withResolvers<void>();
  let finished = 0;
  const repository = wallets.extend({
    async findOneBy(where: FindOptionsWhere<Wallet>) {
      try {
        return await wallets.findOneByOrFail(where);
      } finally {
        // Both reads must finish before either withdrawal can write.
        finished += 1;
        if (finished === 2) bothReads.resolve();
        await bothReads.promise;
      }
    },
  });
  const service = new WalletService(repository);
  const results = await Promise.allSettled([
    service.withdrawUnsafe(id, 80),
    service.withdrawUnsafe(id, 70),
  ]);
  for (const result of results) {
    if (result.status === "rejected") throw result.reason;
  }

  const balance = await balanceOf(wallets, id);
  assert.ok([20, 30].includes(balance), `Lost update should leave 20 or 30; got ${balance}`);
  console.log(`Lost update: both withdrawals succeeded, balance ${balance}.`);
}

async function expectOneRejection(attempts: Promise<void>[], message: string) {
  const outcomes = await Promise.allSettled(attempts);
  const rejected = outcomes.filter((outcome) => outcome.status === "rejected");
  assert.equal(rejected.length, 1, "Exactly one operation should be rejected");
  const { reason } = rejected[0];
  assert.ok(reason instanceof Error, "The operation should reject with an Error");
  assert.equal(reason.message, message, "Unexpected rejection reason");
}

async function balanceOf(wallets: Repository<Wallet>, id: string) {
  return (await wallets.findOneByOrFail({ id })).balance;
}

async function expectBalances(
  wallets: Repository<Wallet>, sourceId: string, destinationId: string,
  expectedBalances: number[], expectedTotal: number,
) {
  const source = await balanceOf(wallets, sourceId);
  const destination = await balanceOf(wallets, destinationId);
  assert.deepEqual([source, destination], expectedBalances, "Unexpected wallet balances");
  assert.equal(source + destination, expectedTotal, "The total balance should stay the same");
}
