import { randomUUID } from "node:crypto";
import type { DataSource } from "typeorm";
import type { SavedOrder } from "../services/order.service";

export async function withOrder(
  dataSource: DataSource,
  run: (id: string) => Promise<void>,
) {
  const id = randomUUID();
  await dataSource.query(
    "INSERT INTO orders (id, amount, version) VALUES ($1, 100, 1)",
    [id],
  );
  try {
    await run(id);
  } finally {
    await dataSource.query("DELETE FROM orders WHERE id = $1", [id]);
  }
}

export async function readOrder(dataSource: DataSource, id: string) {
  const [order] = await dataSource.query<SavedOrder[]>(
    "SELECT id, amount, version FROM orders WHERE id = $1",
    [id],
  );
  return order ?? null;
}
