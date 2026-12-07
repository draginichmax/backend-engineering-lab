import { NestFactory } from "@nestjs/core";
import { AppModule } from "./app.module";
import { NestNodeApplication, NodeAdapter } from "@nestjs/platform-node";

async function main() {
  const app = await NestFactory.create<NestNodeApplication>(
    AppModule,
    new NodeAdapter(),
    {
      abortOnError: false,
    },
  );
  const port = Number(process.env.PORT ?? 3000);
  await app.listen(port);
  console.log(`Server is running on ${await app.getUrl()}`);
}

main().catch((error: unknown) => {
  console.error(error);
  process.exitCode = 1;
});
