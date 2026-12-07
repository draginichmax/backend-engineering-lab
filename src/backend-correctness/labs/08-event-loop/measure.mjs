// measure-latency.mjs
const baseUrl = "http://localhost:3000";

async function measure(path) {
  const start = performance.now();
  const response = await fetch(`${baseUrl}${path}`);
  await response.text();

  console.log(
    `${path}: ${response.status}, ${Math.round(performance.now() - start)} ms`,
  );
}

// Прогрів з’єднання.
await measure("/lab/ping");

// Baseline.
await measure("/lab/ping");

// Не чекаємо завершення CPU-запиту перед запуском ping.
const cpuRequest = measure("/lab/cpu");

// Цей ping має потрапити в очікування таймера.
await new Promise((resolve) => setTimeout(resolve, 300));
await measure("/lab/ping");

// Цей ping має потрапити вже у виконання циклу.
await new Promise((resolve) => setTimeout(resolve, 1000));
await measure("/lab/ping");

await cpuRequest;
