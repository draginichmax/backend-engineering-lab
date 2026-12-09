const localDatabaseUrl = "postgresql://wallet:wallet@127.0.0.1:55432/wallet_lab";

export function databaseOptions() {
  return {
    type: "postgres" as const,
    url: process.env.DATABASE_URL ?? localDatabaseUrl,
    connectTimeoutMS: 5_000,
  };
}

export function orderQueueConfig() {
  return {
    queueName: process.env.ORDER_QUEUE_NAME ?? "order-documents",
    address: {
      host: process.env.REDIS_HOST ?? "127.0.0.1",
      port: Number(process.env.REDIS_PORT ?? 6379),
    },
  };
}
