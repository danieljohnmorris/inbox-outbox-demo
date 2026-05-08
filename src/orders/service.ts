import { TransactWriteItemsCommand } from "@aws-sdk/client-dynamodb";
import { marshall } from "@aws-sdk/util-dynamodb";
import { randomUUID } from "node:crypto";
import { ddb, NAMES } from "../shared/aws.ts";
import type { OrderCreated } from "../shared/envelope.ts";

export async function createOrder(input: {
  customerId: string;
  amountCents: number;
}): Promise<{ orderId: string; eventId: string }> {
  const orderId = randomUUID();
  const eventId = randomUUID();
  const now = new Date().toISOString();

  const order = {
    orderId,
    customerId: input.customerId,
    amountCents: input.amountCents,
    status: "CREATED",
    createdAt: now,
  };

  const outboxItem = {
    outboxId: eventId,
    type: "OrderCreated",
    source: "orders",
    occurredAt: now,
    status: "PENDING",
    payload: {
      orderId,
      customerId: input.customerId,
      amountCents: input.amountCents,
    } satisfies OrderCreated,
  };

  await ddb.send(
    new TransactWriteItemsCommand({
      TransactItems: [
        { Put: { TableName: NAMES.ordersTable, Item: marshall(order) } },
        { Put: { TableName: NAMES.outboxTable, Item: marshall(outboxItem) } },
      ],
    }),
  );

  return { orderId, eventId };
}
