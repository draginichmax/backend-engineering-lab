import { SpanKind, trace } from "@opentelemetry/api";
import type { Queue } from "bullmq";
import { activeTraceparent, withOrderSpan } from "../telemetry/order-spans";
import type { EventPublisher, OutboxEvent } from "./outbox-relay";

export class BullMqEventPublisher implements EventPublisher {
  constructor(private readonly queue: Queue<OutboxEvent>) {}

  async publish(event: OutboxEvent): Promise<void> {
    const relaySpan = trace.getActiveSpan();
    await withOrderSpan(
      "outbox.queue.add",
      {
        "order.id": event.orderId,
        "event.id": event.id,
        "queue.job.id": event.id,
      },
      async (span) => {
        const traceparent = activeTraceparent();
        const job = await this.queue.add(
          event.eventType,
          traceparent ? { ...event, traceparent } : event,
          {
            jobId: event.id,
            attempts: 3,
            backoff: { type: "fixed", delay: 100 },
            removeOnComplete: false,
            removeOnFail: false,
          },
        );
        if (job.id) {
          span.setAttribute("queue.job.id", job.id);
          relaySpan?.setAttribute("queue.job.id", job.id);
        }
      },
      { kind: SpanKind.PRODUCER },
    );
  }
}
