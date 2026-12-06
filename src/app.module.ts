import "reflect-metadata";
import { Module } from "@nestjs/common";
import { TypeOrmModule } from "@nestjs/typeorm";
import { OrderService } from "./backend-correctness/services/order.service";
import {
  Wallet,
  WalletService,
} from "./backend-correctness/services/wallet.service";

const localDatabaseUrl =
  "postgresql://wallet:wallet@127.0.0.1:55432/wallet_lab";

@Module({
  imports: [
    TypeOrmModule.forRoot({
      type: "postgres",
      url: process.env.DATABASE_URL ?? localDatabaseUrl,
      entities: [Wallet],
      retryAttempts: 0,
      connectTimeoutMS: 5_000,
    }),
    TypeOrmModule.forFeature([Wallet]),
  ],
  providers: [WalletService, OrderService],
})
export class AppModule {}
