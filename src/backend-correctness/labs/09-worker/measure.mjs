const baseUrl = "http://localhost:3000";

async function measure(path) {
  const start = performance.now();
  const response = await fetch(`${baseUrl}${path}`);
  await response.text();

  console.log(
    `${path}: ${response.status}, ${Math.round(performance.now() - start)} ms`,
  );
}
await measure("/lab/ping");

// Baseline.
await measure("/lab/ping");

const cpuRequest = measure("/lab/crypto");

await new Promise((resolve) => setTimeout(resolve, 300));
await measure("/lab/ping");

await new Promise((resolve) => setTimeout(resolve, 1000));
await measure("/lab/ping");

await cpuRequest;
