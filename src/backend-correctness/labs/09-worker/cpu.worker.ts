import { parentPort, workerData } from "node:worker_threads";

const { durationMs } = workerData;

const start = performance.now();
let result = 0;

while (performance.now() - start < durationMs) {
  result += Math.sqrt(Math.random());
}

parentPort?.postMessage({
  durationMs: performance.now() - start,
  result,
});
