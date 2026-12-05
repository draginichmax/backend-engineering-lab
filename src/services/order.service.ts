import { Injectable } from "@nestjs/common";
import { DataSource, QueryFailedError } from "typeorm";

export interface SavedOrder {
  id: string;
  amount: number;
  version: number;
}

export const SAVE_ORDER_SQL = `
  UPDATE orders
  SET amount = $3, version = version + 1
  WHERE id = $1 AND version = $2
  RETURNING id, amount, version
`;

export interface OrderIncreaseRead {
  attempt: number;
  amount: number;
  version: number;
  nextAmount: number;
}

export async function increaseOrderAmountWithRetry(
  dataSource: DataSource,
  id: string,
  delta: number,
  maxAttempts: number,
  afterRead?: (read: OrderIncreaseRead) => Promise<void>,
): Promise<SavedOrder> {
  if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1) {
    throw new RangeError("maxAttempts must be a positive integer");
  }

  for (let attempt = 1; ; attempt += 1) {
    try {
      // TypeORM rolls back and releases this transaction's runner before retrying.
      return await dataSource.transaction("REPEATABLE READ", async (session) => {
        const [order] = await session.query<SavedOrder[]>(
          "SELECT id, amount, version FROM orders WHERE id = $1",
          [id],
        );
        if (!order) throw new Error("Order not found");

        const { amount, version } = order;
        const nextAmount = amount + delta;
        await afterRead?.({ attempt, amount, version, nextAmount });

        const [rows] = await session.query<[SavedOrder[], number]>(
          SAVE_ORDER_SQL,
          [id, version, nextAmount],
        );
        const [saved] = rows;
        if (!saved) throw new Error("Order was not updated");
        return saved;
      });
    } catch (error) {
      const serializationFailure =
        error instanceof QueryFailedError && error.driverError.code === "40001";
      if (!serializationFailure || attempt === maxAttempts) throw error;
    }
  }
}

@Injectable()
export class OrderService {
  constructor(private readonly dataSource: DataSource) {}

  async saveOrder(
    id: string,
    expectedVersion: number,
    newAmount: number,
  ): Promise<SavedOrder | null> {
    // TypeORM's PostgreSQL driver returns [rows, rowCount] for a raw UPDATE.
    const parameters = [id, expectedVersion, newAmount];
    const [rows] = await this.dataSource.query<[SavedOrder[], number]>(SAVE_ORDER_SQL, parameters);

    return rows[0] ?? null;
  }
}
