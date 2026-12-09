import { setTimeout as delay } from "node:timers/promises";
import { Queue } from "bullmq";
import { DataSource } from "typeorm";
import { BullMqEventPublisher } from "./app/bullmq-event-publisher";
import { OutboxRelay, type OutboxEvent } from "./app/outbox-relay";
import { databaseOptions, orderQueueConfig } from "./app/runtime-config";
import { shutdownTelemetry } from "./telemetry/sdk";

const pauseBetweenPasses = 1_000;

async function main() {
  const shutdown = new AbortController();
  const stop = () => shutdown.abort();
  process.on("SIGINT", stop);
  process.on("SIGTERM", stop);

  const db = new DataSource(databaseOptions());
  const { queueName, address } = orderQueueConfig();
  let delivery: { queue: Queue<OutboxEvent>; relay: OutboxRelay } | undefined;

  try {
    await db.initialize();
    console.log(`Relay started for ${queueName}`);
    while (!shutdown.signal.aborted) {
      try {
        if (!delivery) {
          const queue = new Queue<OutboxEvent>(queueName, {
            connection: {
              ...address,
              connectTimeout: 5_000,
              commandTimeout: 5_000,
              enableOfflineQueue: false,
              maxRetriesPerRequest: 1,
              retryStrategy: (attempt) => attempt < 3 ? 100 : null,
            },
          });
          queue.on("error", (error) => console.error("Relay queue error", error));
          delivery = { queue, relay: new OutboxRelay(db, new BullMqEventPublisher(queue)) };
          await queue.waitUntilReady();
        }

        if (!shutdown.signal.aborted) await delivery.relay.runOnce();
      } catch (error) {
        console.error("Relay pass failed", error);
        const queue = delivery?.queue;
        delivery = undefined;
        await queue?.close().catch((closeError: unknown) => console.error("Relay queue close failed", closeError));
      }

      try {
        await delay(pauseBetweenPasses, undefined, { signal: shutdown.signal });
      } catch (error) {
        if (!shutdown.signal.aborted) throw error;
      }
    }
  } finally {
    try {
      try {
        await delivery?.queue.close();
      } finally {
        if (db.isInitialized) await db.destroy();
      }
    } finally {
      process.off("SIGINT", stop);
      process.off("SIGTERM", stop);
    }
  }
}

void main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
}).finally(shutdownTelemetry);
