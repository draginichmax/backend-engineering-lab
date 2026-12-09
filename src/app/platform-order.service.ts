import {
  BadRequestException,
  ConflictException,
  Injectable,
  NotFoundException,
} from "@nestjs/common";
import { trace } from "@opentelemetry/api";
import { InjectRepository } from "@nestjs/typeorm";
import { Repository } from "typeorm";
import { isCanonicalOrderAmount } from "./order-amount";
import { PlatformOrder } from "./platform-order";
import { randomUUID } from "node:crypto";
import { activeTraceparent, withOrderSpan } from "../telemetry/order-spans";

@Injectable()
export class PlatformOrderService {
  public constructor(
    @InjectRepository(PlatformOrder)
    private readonly orderRepository: Repository<PlatformOrder>,
  ) {}

  async createOrder(
    idempotencyKey: string,
    amount: string,
  ): Promise<PlatformOrder> {
    if (!isCanonicalOrderAmount(amount)) {
      throw new BadRequestException(
        "Amount must be positive with up to 8 integer digits and exactly 2 decimal digits",
      );
    }

    await this.orderRepository.query(
      `INSERT INTO platform_orders (id, idempotency_key, amount)
       VALUES ($1, $2, $3)
       ON CONFLICT (idempotency_key) DO NOTHING`,
      [randomUUID(), idempotencyKey, amount],
    );

    const order = await this.orderRepository.findOne({
      where: { idempotencyKey },
    });
    if (!order) {
      throw new Error("Order not found after insert");
    }
    if (order.amount !== amount) {
      throw new ConflictException("already exists");
    }

    return { ...order };
  }

  async transitionOrder(
    id: string,
    target: "confirmed" | "cancelled",
  ): Promise<PlatformOrder> {
    return this.orderRepository.manager.transaction("READ COMMITTED", async (manager) => {
      const [rows] = await manager.query<[PlatformOrder[], number]>(
        `UPDATE platform_orders
         SET status = $2, version = version + 1
         WHERE id = $1 AND status = 'pending'
         RETURNING id, idempotency_key AS "idempotencyKey", amount, status, version`,
        [id, target],
      );
      const [updated] = rows;
      if (updated) {
        if (updated.status === "confirmed") {
          const eventId = randomUUID();
          trace.getActiveSpan()?.setAttribute("event.id", eventId);
          await withOrderSpan("outbox.write", { "order.id": updated.id, "event.id": eventId }, async () => {
            await manager.query(
              `INSERT INTO outbox (id, order_id, event_type, payload, traceparent)
               VALUES ($1, $2, $3, $4, $5)`,
              [
                eventId,
                updated.id,
                "order.confirmed",
                JSON.stringify({ orderId: updated.id, amount: updated.amount }),
                activeTraceparent() ?? null,
              ],
            );
          });
        }
        return updated;
      }

      const order = await manager.getRepository(PlatformOrder).findOneBy({ id });
      if (!order) {
        throw new NotFoundException("Order not found");
      }
      if (order.status === target) {
        return { ...order };
      }

      throw new ConflictException(`Cannot transition order from ${order.status} to ${target}`);
    });
  }
}
