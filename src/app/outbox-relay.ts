import { SpanStatusCode } from "@opentelemetry/api";
import type { DataSource } from "typeorm";
import { contextFromTraceparent, orderTracer, withOrderSpan } from "../telemetry/order-spans";

export interface OutboxEvent {
  id: string;
  orderId: string;
  eventType: string;
  payload: unknown;
  traceparent?: string;
}

export interface EventPublisher {
  publish(event: OutboxEvent): Promise<void>;
}

const batchSize = 100;

export class OutboxRelay {
  constructor(
    private readonly db: DataSource,
    private readonly publisher: EventPublisher,
  ) {}

  async runOnce(): Promise<void> {
    const readStarted = performance.timeOrigin + performance.now();
    const events = await this.db.query<(Omit<OutboxEvent, "traceparent"> & { traceparent: string | null })[]>(
      `SELECT id, order_id AS "orderId", event_type AS "eventType", payload, traceparent
       FROM outbox
       WHERE published_at IS NULL
       ORDER BY created_at, id
       LIMIT $1`,
      [batchSize],
    );
    const readFinished = performance.timeOrigin + performance.now();

    for (const { traceparent, ...event } of events) {
      const attributes = { "order.id": event.orderId, "event.id": event.id };
      await withOrderSpan("outbox.relay", attributes, async () => {
        // The parent context is available only after the SELECT returns.
        const read = orderTracer.startSpan("outbox.read", {
          attributes: { ...attributes, "result.status": "success" },
          startTime: readStarted,
        });
        read.setStatus({ code: SpanStatusCode.OK });
        read.end(readFinished);

        await this.publisher.publish(event);
        await this.db.query(
          `UPDATE outbox SET published_at = now() WHERE id = $1`,
          [event.id],
        );
      }, { parent: contextFromTraceparent(traceparent), startTime: readStarted });
    }
  }
}
