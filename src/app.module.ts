import "reflect-metadata";
import { Module } from "@nestjs/common";
import { TypeOrmModule } from "@nestjs/typeorm";
import { OrderService } from "./backend-correctness/services/order.service";
import {
  Wallet,
  WalletService,
} from "./backend-correctness/services/wallet.service";
import { EventLoopController } from "./backend-correctness/labs/08-event-loop";
import { WorkerController } from "./backend-correctness/labs/09-worker";
import { PlatformOrder } from "./app/platform-order";
import { PlatformOrderModule } from "./app/platform-order.module";

const localDatabaseUrl =
  "postgresql://wallet:wallet@127.0.0.1:55432/wallet_lab";

@Module({
  imports: [
    TypeOrmModule.forRoot({
      type: "postgres",
      url: process.env.DATABASE_URL ?? localDatabaseUrl,
      entities: [Wallet, PlatformOrder],
      retryAttempts: 0,
      connectTimeoutMS: 5_000,
    }),
    TypeOrmModule.forFeature([Wallet]),
    PlatformOrderModule,
  ],
  controllers: [EventLoopController, WorkerController],
  providers: [WalletService, OrderService],
})
export class AppModule {}
