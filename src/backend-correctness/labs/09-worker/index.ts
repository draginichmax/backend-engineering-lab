import { Controller, Get } from "@nestjs/common";
import { pbkdf2 } from "node:crypto";
import { join } from "node:path";
import { Worker } from "worker_threads";

@Controller("lab")
export class WorkerController {
  @Get("crypto")
  async crypto() {
    const start = performance.now();

    return new Promise((resolve, reject) => {
      pbkdf2(
        "lab-password",
        "lab-salt",
        10_000_000,
        32,
        "sha256",
        (error, derivedKey) => {
          if (error) {
            reject(error);
            return;
          }

          resolve({
            ok: true,
            durationMs: performance.now() - start,
            keyLength: derivedKey.length,
          });
        },
      );
    });
  }

  @Get("cpu-worker")
  async worker() {
    return new Promise((resolve, reject) => {
      let recieveResult = false;
      const worker = new Worker(join(__dirname, "cpu.worker.js"), {
        workerData: { durationMs: 2500 },
      });

      worker.on("message", (result) => {
        recieveResult = true;
        resolve({ ok: true, result, durationMs: result.durationMs });
      });

      worker.on("error", (err) => {
        reject(err);
      });

      worker.on("exit", (code) => {
        if (!recieveResult) {
          reject(new Error(`Worker stopped with exit code ${code}`));
        }
      });
    });
  }
}
