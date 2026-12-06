import { NestFactory } from "@nestjs/core";
import { DataSource } from "typeorm";
import { AppModule } from "./app.module";
import { runDeadlockLab } from "./backend-correctness/labs";

async function main() {
  const app = await NestFactory.createApplicationContext(AppModule, {
    abortOnError: false,
  });
  try {
    const dataSource = app.get(DataSource);
    // await runRaceConditionLab(dataSource, app.get(WalletService));
    // await runAtomicUpdatesLab(dataSource, app.get(WalletService));
    // await runPessimisticLockingLab(dataSource, app.get(WalletService));
    // await runOrderLab(dataSource, app.get(OrderService));
    // await runIsolationLab(dataSource);
    // await runWriteConflictScenario(dataSource, "READ COMMITTED");
    // await runWriteConflictScenario(dataSource, "REPEATABLE READ");
    // await runOrderRetryLab(dataSource);
    // await runDoctorLab(dataSource)
    await runDeadlockLab(dataSource);
  } finally {
    await app.close();
  }
}

main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
