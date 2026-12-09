import { Queue } from "bullmq";
import { OutboxEvent } from "./outbox-relay";
import { DataSource } from "typeorm";
import { BullMqEventPublisher } from "./bullmq-event-publisher";

export type ReconcileAction =
  | "already_completed"
  | "in_progress"
  | "retried"
  | "published";

export type ReconcileResult = { eventId: string; action: ReconcileAction };

export async function reconcileOrders(
  db: DataSource,
  queue: Queue<OutboxEvent>,
  publishedBefore: Date,
): Promise<ReconcileResult[]> {
  const publisher = new BullMqEventPublisher(queue);

  const events = await db.query<Omit<OutboxEvent, "traceparent">[]>(
    `SELECT o.id, o.order_id AS "orderId", o.event_type AS "eventType", o.payload
       FROM outbox o
       LEFT JOIN inbox i ON i.event_id = o.id
      WHERE o.published_at < $1
        AND i.event_id IS NULL
      ORDER BY o.created_at, o.id
    `,
    [publishedBefore],
  );

  const result: ReconcileResult[] = [];
  for (const event of events) {
    const job = await queue.getJob(event.id);

    if (!job?.id) {
      await publisher.publish(event);
      result.push({ eventId: event.id, action: "published" });
      continue;
    }

    const jobState = await queue.getJobState(job?.id);

    if (jobState === "completed") {
      result.push({ eventId: event.id, action: "already_completed" });
      continue;
    }

    if (jobState === "failed") {
      await job.retry("failed");
      result.push({ eventId: event.id, action: "retried" });
      continue;
    }

    result.push({ eventId: event.id, action: "in_progress" });
  }

  return result;
}
