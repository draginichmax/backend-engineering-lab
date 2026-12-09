import { SpanKind } from "@opentelemetry/api";
import { Worker, type ConnectionOptions, type Processor } from "bullmq";
import { contextFromTraceparent, withOrderSpan } from "../telemetry/order-spans";
import type { OrderDocumentHandler } from "./order-document-handler";

const uuid = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

export function createOrderProcessor(handler: OrderDocumentHandler): Processor<unknown, void> {
  return async (job) => {
    const event = job.data;
    if (typeof event !== "object" || event === null || Array.isArray(event)) {
      throw new Error("Expected an order event object");
    }
    if (!("id" in event) || typeof event.id !== "string" || !uuid.test(event.id)) {
      throw new Error("Order event ID must be a UUID");
    }
    if (!("orderId" in event) || typeof event.orderId !== "string" || !uuid.test(event.orderId)) {
      throw new Error("Order ID must be a UUID");
    }
    if (!("eventType" in event) || event.eventType !== "order.confirmed") {
      throw new Error("Unsupported order event type");
    }

    const message = {
      id: event.id,
      orderId: event.orderId,
      eventType: event.eventType,
      payload: "payload" in event ? event.payload : undefined,
    };
    const attributes = {
      "order.id": message.orderId,
      "event.id": message.id,
      "queue.job.id": job.id,
    };
    const parent = contextFromTraceparent("traceparent" in event ? event.traceparent : undefined);
    await withOrderSpan("orders.worker.process", attributes, async () => {
      await withOrderSpan("orders.document.handle", attributes, () => handler.handle(message));
    }, { parent, kind: SpanKind.CONSUMER });
  };
}

export function createOrderWorker(
  queueName: string,
  connection: ConnectionOptions,
  handler: OrderDocumentHandler,
): Worker<unknown, void> {
  return new Worker(queueName, createOrderProcessor(handler), {
    connection,
    autorun: false,
  });
}
