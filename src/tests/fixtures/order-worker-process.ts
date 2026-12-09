import { once } from "node:events";
import { Worker } from "bullmq";
import { DataSource } from "typeorm";
import { OrderDocumentHandler } from "../../app/order-document-handler";
import { createOrderProcessor } from "../../app/order-worker";
import type { OutboxEvent } from "../../app/outbox-relay";

async function main() {
  const { TEST_DATABASE_URL, TEST_REDIS_HOST, TEST_REDIS_PORT, TEST_QUEUE_NAME } = process.env;
  if (!TEST_DATABASE_URL || !TEST_REDIS_HOST || !TEST_REDIS_PORT || !TEST_QUEUE_NAME || !process.send) {
    throw new Error("The test worker requires connection settings and an IPC channel");
  }
  const send = process.send.bind(process);
  const pauseAfterCommit = process.argv.includes("--pause-after-commit");
  const db = new DataSource({ type: "postgres", url: TEST_DATABASE_URL });
  await db.initialize();

  const processOrder = createOrderProcessor(new OrderDocumentHandler(db));
  const worker = new Worker<unknown, void>(TEST_QUEUE_NAME, async (job) => {
    await processOrder(job);
    const { id: eventId } = job.data as OutboxEvent;

    const released = pauseAfterCommit
      ? once(process, "message", { signal: AbortSignal.timeout(30_000) })
      : undefined;
    send({ type: "handler-committed", jobId: job.id, eventId });
    const permission = await released;
    if (pauseAfterCommit && permission?.[0] !== "release-processor") {
      throw new Error("Expected permission to complete the processor");
    }
  }, {
    connection: {
      host: TEST_REDIS_HOST,
      port: Number(TEST_REDIS_PORT),
      maxRetriesPerRequest: null,
    },
    autorun: false,
    lockDuration: 6_000,
    stalledInterval: 2_000,
    maxStalledCount: 1,
  });
  worker.on("error", (error) => console.error(error));
  worker.on("failed", (job, error) => console.error(`Job ${job?.id} failed`, error));
  await worker.run();
}

process.once("disconnect", () => process.exit(1));
void main().catch((error: unknown) => {
  console.error(error);
  process.exit(1);
});
