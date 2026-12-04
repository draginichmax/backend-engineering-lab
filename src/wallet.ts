import { Injectable } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Column, Entity, PrimaryColumn, Repository } from 'typeorm';

@Entity()
export class Wallet {
  @PrimaryColumn('uuid')
  id!: string;

  @Column('integer')
  balance!: number;
}

@Injectable()
export class WalletService {
  constructor(
    @InjectRepository(Wallet)
    private readonly repository: Pick<Repository<Wallet>, 'findOneBy' | 'save'>,
  ) {}

  async withdraw(walletId: string, amount: number) {
    const wallet = await this.repository.findOneBy({ id: walletId });

    if (!wallet) {
      throw new Error('Wallet not found');
    }

    if (wallet.balance < amount) {
      throw new Error('Insufficient funds');
    }

    wallet.balance -= amount;

    await this.repository.save(wallet);
  }
}
