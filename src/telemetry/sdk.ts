import { basename } from "node:path";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { NodeSDK } from "@opentelemetry/sdk-node";

const serviceNames: Record<string, string> = {
  "main.js": "orders-api",
  "relay-main.js": "orders-relay",
  "worker-main.js": "orders-worker",
};

let sdk: NodeSDK | undefined;
let shutdown: Promise<void> | undefined;

export function startTelemetry(): void {
  if (sdk) return;

  const entrypoint = basename(process.argv[1] ?? "");
  sdk = new NodeSDK({
    serviceName: process.env.OTEL_SERVICE_NAME ?? serviceNames[entrypoint] ?? "orders",
    // Outbox rows and job data carry only a W3C traceparent; keep the format fixed
    // instead of letting OTEL_PROPAGATORS add baggage or switch formats.
    textMapPropagator: new W3CTraceContextPropagator(),
    // No auto-instrumentations: HTTP headers and SQL text never become span attributes.
    instrumentations: [],
    metricReaders: [],
    logRecordProcessors: [],
  });
  sdk.start();
}

export async function shutdownTelemetry(): Promise<void> {
  if (sdk && !shutdown) {
    shutdown = sdk.shutdown().catch((error: unknown) => {
      console.error("OpenTelemetry shutdown failed", error);
    });
  }
  await shutdown;
}
