import { Entity, PrimaryGeneratedColumn, Column } from "typeorm";

@Entity("platform_orders")
export class PlatformOrder {
  @PrimaryGeneratedColumn("uuid")
  id: string;

  @Column({ type: "numeric", precision: 10, scale: 2 })
  amount: string;

  @Column({
    name: "idempotency_key",
  })
  idempotencyKey: string;

  @Column()
  status: string;

  @Column()
  version: number;
}
