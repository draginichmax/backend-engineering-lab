import { NestFactory } from "@nestjs/core";
import { AppModule } from "./app.module";
import { NestNodeApplication, NodeAdapter } from "@nestjs/platform-node";
import { shutdownTelemetry } from "./telemetry/sdk";

async function main() {
  const app = await NestFactory.create<NestNodeApplication>(
    AppModule,
    new NodeAdapter(),
    {
      abortOnError: false,
    },
  );
  try {
    app.enableShutdownHooks(["SIGINT", "SIGTERM"]);
    const port = Number(process.env.PORT ?? 3000);
    await app.listen(port);
    console.log(`Server is running on ${await app.getUrl()}`);
  } catch (error) {
    await app.close();
    throw error;
  }
}

void main().catch(async (error: unknown) => {
  console.error(error);
  process.exitCode = 1;
  await shutdownTelemetry();
});
