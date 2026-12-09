import { once } from "node:events";
import { createServer } from "node:http";

interface OtlpAttribute {
  key: string;
  value: { stringValue?: string };
}

interface OtlpSpan {
  name: string;
  traceId: string;
  spanId: string;
  parentSpanId?: string;
  startTimeUnixNano: string;
  endTimeUnixNano: string;
  attributes: OtlpAttribute[];
}

interface TraceExport {
  resourceSpans: {
    resource: { attributes: OtlpAttribute[] };
    scopeSpans: { spans: OtlpSpan[] }[];
  }[];
}

export async function startTraceCollector() {
  const spans: (OtlpSpan & { service: string | undefined })[] = [];
  const errors: unknown[] = [];
  const server = createServer(async (request, response) => {
    try {
      if (request.method !== "POST" || request.url !== "/v1/traces") {
        response.writeHead(404).end();
        return;
      }
      const chunks: Buffer[] = [];
      for await (const chunk of request) chunks.push(chunk);
      const body: TraceExport = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      for (const { resource, scopeSpans } of body.resourceSpans) {
        const service = resource.attributes.find(({ key }) => key === "service.name")?.value.stringValue;
        for (const scope of scopeSpans) {
          for (const span of scope.spans) spans.push({ ...span, service });
        }
      }
      response.writeHead(200, { "content-type": "application/json" }).end("{}");
    } catch (error) {
      errors.push(error);
      response.writeHead(400).end();
    }
  });

  server.listen(0, "127.0.0.1");
  await once(server, "listening", { signal: AbortSignal.timeout(5_000) });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Missing OTLP collector address");

  return {
    endpoint: `http://127.0.0.1:${address.port}/v1/traces`,
    spans,
    errors,
    close: () => new Promise<void>((resolve, reject) => {
      server.close((error) => error ? reject(error) : resolve());
      server.closeAllConnections();
    }),
  };
}
