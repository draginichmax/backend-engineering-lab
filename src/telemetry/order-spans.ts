import {
  context,
  propagation,
  ROOT_CONTEXT,
  SpanStatusCode,
  trace,
  type Attributes,
  type Context,
  type Span,
  type SpanOptions,
} from "@opentelemetry/api";

export const orderTracer = trace.getTracer("backend-engineering-lab.orders");

export function activeTraceparent(): string | undefined {
  const carrier: { traceparent?: string } = {};
  propagation.inject(context.active(), carrier);
  return carrier.traceparent;
}

export function contextFromTraceparent(traceparent: unknown): Context {
  return typeof traceparent === "string"
    ? propagation.extract(ROOT_CONTEXT, { traceparent })
    : ROOT_CONTEXT;
}

export async function withOrderSpan<T>(
  name: string,
  attributes: Attributes,
  run: (span: Span) => Promise<T>,
  options: SpanOptions & { parent?: Context } = {},
): Promise<T> {
  const { parent = context.active(), ...spanOptions } = options;
  return orderTracer.startActiveSpan(name, { ...spanOptions, attributes }, parent, async (span) => {
    try {
      const result = await run(span);
      span.setAttribute("result.status", "success");
      span.setStatus({ code: SpanStatusCode.OK });
      return result;
    } catch (error) {
      span.setAttribute("result.status", "error");
      span.setStatus({ code: SpanStatusCode.ERROR });
      throw error;
    } finally {
      span.end();
    }
  });
}
