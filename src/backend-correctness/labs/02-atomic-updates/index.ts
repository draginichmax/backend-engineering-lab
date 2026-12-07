import assert from "node:assert/strict";
import type { DataSource } from "typeorm";
import type { WalletService } from "../../services/wallet.service";
import {
  balanceOf,
  expectOneRejection,
  withWallets,
} from "../../helpers/wallet-fixtures";

export async function runAtomicUpdatesLab(
  db: DataSource,
  service: WalletService,
) {
  await withWallets(db, [1000], async (wallets, [id]) => {
    await expectOneRejection(
      [service.withdraw(id, 700), service.withdraw(id, 700)],
      "Insufficient funds or wallet not found",
    );

    assert.equal(
      await balanceOf(wallets, id),
      300,
      "Atomic withdrawals should leave 300",
    );
    console.log(
      "Atomic withdrawals: one succeeded, one rejected, balance 300.",
    );
  });
}
