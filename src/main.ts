import { NestFactory } from "@nestjs/core";
import { DataSource } from "typeorm";
import { AppModule } from "./app.module";
import { OrderService } from "./services/order.service";
import { WalletService } from "./services/wallet.service";
import {
  runDoctorLab,
  runIsolationLab,
  runOrderLab,
  runOrderRetryLab,
  runWalletLab,
  runWriteConflictScenario,
} from "./labs";

async function main() {
  const app = await NestFactory.createApplicationContext(AppModule, {
    abortOnError: false,
  });
  try {
    const dataSource = app.get(DataSource);
    // await runWalletLab(dataSource, app.get(WalletService));
    // await runOrderLab(dataSource, app.get(OrderService));
    // await runIsolationLab(dataSource);
    // await runWriteConflictScenario(dataSource, "READ COMMITTED");
    // await runWriteConflictScenario(dataSource, "REPEATABLE READ");
    // await runOrderRetryLab(dataSource);
    await runDoctorLab(dataSource);
  } finally {
    await app.close();
  }
}

main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
