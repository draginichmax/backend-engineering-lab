import { Controller, Get } from "@nestjs/common";

@Controller("lab")
export class EventLoopController {
  @Get("ping")
  ping() {
    return { ok: true };
  }

  @Get("wait")
  async wait() {
    const start = Date.now();
    await new Promise((resolve) => setTimeout(resolve, 2500));
    return { ok: true, durationMs: Date.now() - start };
  }

  @Get("cpu")
  async cpu() {
    await new Promise((resolve) => setTimeout(resolve, 1000));

    console.log("CPU loop started");
    const start = Date.now();
    let result = 0;

    while (Date.now() - start < 2500) {
      result += Math.sqrt(Math.random());
    }

    return {
      ok: true,
      durationMs: Date.now() - start,
      result,
    };
  }
}
