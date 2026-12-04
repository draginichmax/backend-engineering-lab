import 'reflect-metadata';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { getRepositoryToken, TypeOrmModule } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { Wallet, WalletService } from './wallet';

@Module({
  imports: [
    TypeOrmModule.forRoot({
      type: 'postgres',
      url: process.env.DATABASE_URL ?? 'postgresql://wallet:wallet@127.0.0.1:55432/wallet_lab',
      entities: [Wallet],
      retryAttempts: 0,
      connectTimeoutMS: 5_000,
    }),
    TypeOrmModule.forFeature([Wallet]),
  ],
  providers: [WalletService],
})
class LabModule {}

async function runLab() {
  const app = await NestFactory.createApplicationContext(LabModule, { abortOnError: false });

  try {
    const repository = app.get<Repository<Wallet>>(getRepositoryToken(Wallet));
    await repository.query(`CREATE TABLE IF NOT EXISTS wallet (
      id uuid PRIMARY KEY,
      balance integer NOT NULL
    )`);

    const sequentialId = randomUUID();
    const concurrentId = randomUUID();
    await repository.insert([
      { id: sequentialId, balance: 100 },
      { id: concurrentId, balance: 100 },
    ]);

    try {
      const service = app.get(WalletService);
      await service.withdraw(sequentialId, 80);
      await assert.rejects(service.withdraw(sequentialId, 70), { message: 'Insufficient funds' });
      const sequentialWallet = await repository.findOneByOrFail({ id: sequentialId });
      assert.equal(sequentialWallet.balance, 20);
      console.log('Послідовно: 80 списано, 70 відхилено. Баланс: 20.');

      const bothReads = Promise.withResolvers<void>();
      let reads = 0;
      const concurrentService = new WalletService({
        async findOneBy(where) {
          try {
            const wallet = await repository.findOneByOrFail(where);
            console.log(`Зчитано баланс: ${wallet.balance}`);
            return wallet;
          } finally {
            reads += 1;
            if (reads === 2) bothReads.resolve();
            // Hold each result until both SELECTs have finished.
            await bothReads.promise;
          }
        },
        save: repository.save.bind(repository),
      });

      const results = await Promise.allSettled([
        concurrentService.withdraw(concurrentId, 80),
        concurrentService.withdraw(concurrentId, 70),
      ]);
      for (const result of results) {
        if (result.status === 'rejected') throw result.reason;
      }

      const concurrentWallet = await repository.findOneByOrFail({ id: concurrentId });
      assert.ok([20, 30].includes(concurrentWallet.balance));
      console.log(`Конкурентно: обидва списання успішні. Баланс: ${concurrentWallet.balance}.`);
    } finally {
      await repository.delete([sequentialId, concurrentId]);
    }
  } finally {
    await app.close();
  }
}

runLab().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
