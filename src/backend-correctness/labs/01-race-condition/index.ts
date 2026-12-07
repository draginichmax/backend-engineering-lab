import assert from "node:assert/strict";
import type { DataSource, FindOptionsWhere, Repository } from "typeorm";
import { Wallet, WalletService } from "../../services/wallet.service";
import { balanceOf, withWallets } from "../../helpers/wallet-fixtures";

export async function runRaceConditionLab(
  db: DataSource,
  service: WalletService,
) {
  await withWallets(
    db,
    [100, 100],
    async (wallets, [sequentialId, concurrentId]) => {
      await service.withdrawUnsafe(sequentialId, 80);
      await assert.rejects(service.withdrawUnsafe(sequentialId, 70), {
        message: "Insufficient funds",
      });
      assert.equal(
        await balanceOf(wallets, sequentialId),
        20,
        "Sequential withdrawals should leave 20",
      );
      console.log(
        "Sequential withdrawals: 80 debited, 70 rejected, balance 20.",
      );

      await checkLostUpdate(wallets, concurrentId);
    },
  );
}

async function checkLostUpdate(wallets: Repository<Wallet>, id: string) {
  const bothReads = Promise.withResolvers<void>();
  let finished = 0;
  const repository = wallets.extend({
    async findOneBy(where: FindOptionsWhere<Wallet>) {
      try {
        return await wallets.findOneByOrFail(where);
      } finally {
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
  assert.ok(
    [20, 30].includes(balance),
    `Lost update should leave 20 or 30; got ${balance}`,
  );
  console.log(`Lost update: both withdrawals succeeded, balance ${balance}.`);
}
