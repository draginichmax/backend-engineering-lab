import type { Queue } from "bullmq";
import type { OutboxEvent } from "./outbox-relay";

export async function replayFailedOrderJob(
  queue: Queue<OutboxEvent>,
  jobId: string,
): Promise<void> {
  const job = await queue.getJob(jobId);
  if (!job) {
    throw new Error(`Order job ${jobId} does not exist`);
  }

  const state = await job.getState();
  if (state !== "failed") {
    throw new Error(`Cannot replay order job ${jobId} in state ${state}`);
  }

  await job.retry("failed");
}
