import { DataSource } from "typeorm";
import { OrderDocumentHandler } from "./app/order-document-handler";
import { createOrderWorker } from "./app/order-worker";
import { databaseOptions, orderQueueConfig } from "./app/runtime-config";
import { shutdownTelemetry } from "./telemetry/sdk";

async function main() {
  const shutdown = new AbortController();
  const stop = () => shutdown.abort();
  process.on("SIGINT", stop);
  process.on("SIGTERM", stop);

  const db = new DataSource(databaseOptions());
  try {
    await db.initialize();
    if (shutdown.signal.aborted) return;

    const { queueName, address } = orderQueueConfig();
    const worker = createOrderWorker(queueName, {
      ...address,
      maxRetriesPerRequest: null,
    }, new OrderDocumentHandler(db));

    try {
      worker.on("error", (error) => console.error("Worker error", error));
      worker.on("failed", (job, error) => {
        console.error(`Job ${job?.id} failed on attempt ${job?.attemptsMade}`, error);
      });
      console.log(`Worker started for ${queueName}`);
      const stopped = new Promise<void>((resolve) => {
        shutdown.signal.addEventListener("abort", () => resolve(), { once: true });
      });
      await Promise.race([worker.run(), stopped]);
    } finally {
      await worker.close();
    }
  } finally {
    try {
      if (db.isInitialized) await db.destroy();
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
