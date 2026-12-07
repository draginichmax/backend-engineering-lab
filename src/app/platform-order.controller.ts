import { Body, Controller, HttpCode, HttpStatus, Param, ParseUUIDPipe, Post } from "@nestjs/common";
import { PlatformOrderService } from "./platform-order.service";

@Controller("orders")
export class PlatformOrderController {
  constructor(private readonly orders: PlatformOrderService) {}

  @Post()
  createOrder(
    @Body("idempotencyKey", ParseUUIDPipe) idempotencyKey: string,
    @Body("amount") amount: string,
  ) {
    return this.orders.createOrder(idempotencyKey, amount);
  }

  @Post(":id/confirm")
  @HttpCode(HttpStatus.OK)
  confirmOrder(@Param("id", ParseUUIDPipe) id: string) {
    return this.orders.transitionOrder(id, "confirmed");
  }

  @Post(":id/cancel")
  @HttpCode(HttpStatus.OK)
  cancelOrder(@Param("id", ParseUUIDPipe) id: string) {
    return this.orders.transitionOrder(id, "cancelled");
  }
}
