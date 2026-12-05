import { Injectable } from "@nestjs/common";
import { InjectRepository } from "@nestjs/typeorm";
import { Column, Entity, PrimaryColumn, Repository } from "typeorm";

export const MAX_WALLET_BALANCE = 2_147_483_647;

function isValidAmount(amount: number) {
  return Number.isInteger(amount) && amount > 0 && amount <= MAX_WALLET_BALANCE;
}

@Entity()
export class Wallet {
  @PrimaryColumn("uuid")
  id!: string;

  @Column("integer")
  balance!: number;
}

@Injectable()
export class WalletService {
  constructor(
    @InjectRepository(Wallet)
    private readonly repository: Repository<Wallet>,
  ) {}

  async withdraw(walletId: string, amount: number) {
    if (!isValidAmount(amount)) {
      throw new RangeError(
        "Withdrawal amount must be a positive PostgreSQL integer",
      );
    }

    const result = await this.repository
      .createQueryBuilder()
      .update(Wallet)
      .set({ balance: () => "balance - :amount" })
      .where("id = :walletId AND balance >= :amount", { walletId, amount })
      .execute();

    if (result.affected === 0) {
      throw new Error("Insufficient funds or wallet not found");
    }
  }

  async withdrawUnsafe(walletId: string, amount: number) {
    const wallet = await this.repository.findOneBy({ id: walletId });

    if (!wallet) {
      throw new Error("Wallet not found");
    }

    if (wallet.balance < amount) {
      throw new Error("Insufficient funds");
    }

    wallet.balance -= amount;

    await this.repository.save(wallet);
  }

  async transfer(fromId: string, toId: string, amount: number) {
    if (!isValidAmount(amount)) {
      throw new RangeError(
        "Transfer amount must be a positive PostgreSQL integer",
      );
    }

    const sourceId = fromId.toLowerCase();
    const destinationId = toId.toLowerCase();
    if (sourceId === destinationId) {
      throw new Error("Source and destination wallets must differ");
    }

    await this.repository.manager.transaction(
      "READ COMMITTED",
      async (manager) => {
        const wallets = manager.getRepository(Wallet);
        // Lock in ID order even when the transfer direction is reversed.
        const lockedWallets = await wallets
          .createQueryBuilder("wallet")
          .where("wallet.id IN (:...ids)", { ids: [sourceId, destinationId] })
          .orderBy("wallet.id", "ASC")
          .setLock("pessimistic_write")
          .getMany();

        const fromWallet = lockedWallets.find(
          (wallet) => wallet.id === sourceId,
        );
        const toWallet = lockedWallets.find(
          (wallet) => wallet.id === destinationId,
        );
        if (!fromWallet || !toWallet) {
          throw new Error("Wallet not found");
        }

        if (fromWallet.balance < amount) {
          throw new Error("Insufficient funds");
        }

        await wallets.update(fromWallet.id, {
          balance: fromWallet.balance - amount,
        });
        await wallets.update(toWallet.id, {
          balance: toWallet.balance + amount,
        });
      },
    );
  }
}
