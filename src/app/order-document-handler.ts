import { randomUUID } from "node:crypto";
import type { DataSource } from "typeorm";
import { isCanonicalOrderAmount } from "./order-amount";
import type { OutboxEvent } from "./outbox-relay";

export class OrderDocumentHandler {
  constructor(private readonly db: DataSource) {}

  async handle(event: OutboxEvent): Promise<void> {
    if (event.eventType !== "order.confirmed") {
      throw new Error(`Unsupported event type: ${event.eventType}`);
    }

    const { payload } = event;
    if (
      typeof payload !== "object" ||
      payload === null ||
      Array.isArray(payload) ||
      !("orderId" in payload) ||
      payload.orderId !== event.orderId ||
      !("amount" in payload) ||
      !isCanonicalOrderAmount(payload.amount)
    ) {
      throw new Error("Invalid order.confirmed payload");
    }
    const { amount } = payload;

    await this.db.transaction("READ COMMITTED", async (manager) => {
      const [inserted] = await manager.query<{ event_id: string }[]>(
        `INSERT INTO inbox (event_id)
         VALUES ($1)
         ON CONFLICT (event_id) DO NOTHING
         RETURNING event_id`,
        [event.id],
      );
      if (!inserted) return;

      await manager.query(
        `INSERT INTO order_documents (id, order_id, source_event_id, amount)
         VALUES ($1, $2, $3, $4)`,
        [randomUUID(), event.orderId, event.id, amount],
      );
    });
  }
}
