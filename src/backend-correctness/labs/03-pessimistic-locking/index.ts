import assert from "node:assert/strict";
import type { DataSource, Repository } from "typeorm";
import {
  MAX_WALLET_BALANCE,
  type Wallet,
  type WalletService,
} from "../../services/wallet.service";
import {
  balanceOf,
  expectOneRejection,
  withWallets,
} from "../../helpers/wallet-fixtures";

export async function runPessimisticLockingLab(
  db: DataSource,
  service: WalletService,
) {
  await withWallets(db, [1000, 500], async (wallets, [source, destination]) => {
    await expectOneRejection(
      [
        service.transfer(source, destination, 700),
        service.transfer(source, destination, 700),
      ],
      "Insufficient funds",
    );

    await expectBalances(wallets, source, destination, [300, 1200]);
    console.log(
      "Concurrent transfers: one succeeded; balances 300 and 1200, total 1500.",
    );
  });

  await withWallets(
    db,
    [1000, MAX_WALLET_BALANCE],
    async (wallets, [source, destination]) => {
      // The destination overflows after the debit has run.
      await assert.rejects(service.transfer(source, destination, 700), {
        code: "22003",
      });
      await expectBalances(wallets, source, destination, [
        1000,
        MAX_WALLET_BALANCE,
      ]);
      console.log(
        "Transfer rollback: integer overflow left both balances unchanged.",
      );
    },
  );
}

async function expectBalances(
  wallets: Repository<Wallet>,
  source: string,
  destination: string,
  expected: [number, number],
) {
  const sourceBalance = await balanceOf(wallets, source);
  const destinationBalance = await balanceOf(wallets, destination);
  assert.deepEqual(
    [sourceBalance, destinationBalance],
    expected,
    "Unexpected wallet balances",
  );
  assert.equal(
    sourceBalance + destinationBalance,
    expected[0] + expected[1],
    "Unexpected total balance",
  );
}
