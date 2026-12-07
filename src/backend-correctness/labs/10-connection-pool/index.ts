import { DataSource } from "typeorm";

export async function runConnectionPoolLab() {
  const labDb = new DataSource({
    port: 55432,
    password: "wallet",
    username: "wallet",
    database: "wallet_lab",
    type: "postgres",
    extra: {
      max: 2,
      connectionTimeoutMillis: 5000,
    },
  });

  await labDb.initialize();

  const sessionA = labDb.createQueryRunner();
  const sessionB = labDb.createQueryRunner();

  try {
    await sessionA.connect();
    await sessionB.connect();

    await sessionA.startTransaction();
    await sessionA.query("SELECT 1");
    await sessionA.commitTransaction();

    console.log("A: COMMIT виконано, release ще не викликано");

    const start = performance.now();
    const pendingQuery = labDb.query("SELECT 1 AS value").then(
      (result) => {
        console.log(
          `Third query: ${JSON.stringify(result)}, ` +
            `durationMs: ${Math.round(performance.now() - start)}`,
        );
      },
      (error) => {
        console.error(
          `Third query: error after ` +
            `${Math.round(performance.now() - start)} ms`,
          error,
        );
      },
    );

    await new Promise((resolve) => setTimeout(resolve, 1000));

    console.log("Звільняю A");
    await sessionA.release();

    await pendingQuery;
  } finally {
    try {
      await Promise.all([
        sessionA.isReleased ? Promise.resolve() : sessionA.release(),
        sessionB.isReleased ? Promise.resolve() : sessionB.release(),
      ]);
    } finally {
      await labDb.destroy();
    }
  }
}
