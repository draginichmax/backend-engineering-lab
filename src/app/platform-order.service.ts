import {
  BadRequestException,
  ConflictException,
  Injectable,
  NotFoundException,
} from "@nestjs/common";
import { InjectRepository } from "@nestjs/typeorm";
import { Repository } from "typeorm";
import { PlatformOrder } from "./platform-order";
import { randomUUID } from "node:crypto";

const canonicalAmount = /^(?:0|[1-9][0-9]{0,7})\.[0-9]{2}$/;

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
    if (
      typeof amount !== "string" ||
      !canonicalAmount.test(amount) ||
      amount === "0.00"
    ) {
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
    const [rows] = await this.orderRepository.query<[PlatformOrder[], number]>(
      `UPDATE platform_orders
       SET status = $2, version = version + 1
       WHERE id = $1 AND status = 'pending'
       RETURNING id, idempotency_key AS "idempotencyKey", amount, status, version`,
      [id, target],
    );
    const [updated] = rows;
    if (updated) {
      return updated;
    }

    const order = await this.orderRepository.findOneBy({ id });
    if (!order) {
      throw new NotFoundException("Order not found");
    }
    if (order.status === target) {
      return { ...order };
    }

    throw new ConflictException(`Cannot transition order from ${order.status} to ${target}`);
  }
}
