import { Body, Controller, HttpCode, HttpStatus, Param, ParseUUIDPipe, Post } from "@nestjs/common";
import { SpanKind } from "@opentelemetry/api";
import { withOrderSpan } from "../telemetry/order-spans";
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
    return withOrderSpan("orders.confirm", {
      "order.id": id,
      "http.request.method": "POST",
      "http.route": "/orders/:id/confirm",
    }, async (span) => {
      const order = await this.orders.transitionOrder(id, "confirmed");
      span.setAttribute("order.status", order.status);
      return order;
    }, { kind: SpanKind.SERVER });
  }

  @Post(":id/cancel")
  @HttpCode(HttpStatus.OK)
  cancelOrder(@Param("id", ParseUUIDPipe) id: string) {
    return this.orders.transitionOrder(id, "cancelled");
  }
}
