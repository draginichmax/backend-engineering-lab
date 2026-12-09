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
import { databaseOptions } from "./app/runtime-config";
import { shutdownTelemetry } from "./telemetry/sdk";

@Module({
  imports: [
    TypeOrmModule.forRoot({
      ...databaseOptions(),
      entities: [Wallet, PlatformOrder],
      retryAttempts: 0,
    }),
    TypeOrmModule.forFeature([Wallet]),
    PlatformOrderModule,
  ],
  controllers: [EventLoopController, WorkerController],
  providers: [WalletService, OrderService],
})
export class AppModule {
  async onApplicationShutdown(): Promise<void> {
    await shutdownTelemetry();
  }
}
