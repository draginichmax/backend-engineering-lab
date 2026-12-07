import "reflect-metadata";
import { Module } from "@nestjs/common";
import { TypeOrmModule } from "@nestjs/typeorm";
import { PlatformOrderController } from "./platform-order.controller";
import { PlatformOrderService } from "./platform-order.service";
import { PlatformOrder } from "./platform-order";

@Module({
  imports: [TypeOrmModule.forFeature([PlatformOrder])],
  controllers: [PlatformOrderController],
  providers: [PlatformOrderService],
})
export class PlatformOrderModule {}
