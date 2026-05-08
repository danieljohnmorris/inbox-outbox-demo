import { describe, it, beforeAll, expect } from "vitest";
import { GetItemCommand } from "@aws-sdk/client-dynamodb";
import { unmarshall } from "@aws-sdk/util-dynamodb";
import { createOrder } from "../src/orders/service.ts";
import { ddb, NAMES } from "../src/shared/aws.ts";
import { ensureBootstrap } from "./helpers.ts";

beforeAll(async () => {
  await ensureBootstrap();
});

describe("createOrder", () => {
  it("writes order and outbox row atomically", async () => {
    const { orderId, eventId } = await createOrder({
      customerId: "cus_test_atomic",
      amountCents: 100,
    });

    const order = await ddb.send(
      new GetItemCommand({ TableName: NAMES.ordersTable, Key: { orderId: { S: orderId } } }),
    );
    const outbox = await ddb.send(
      new GetItemCommand({ TableName: NAMES.outboxTable, Key: { outboxId: { S: eventId } } }),
    );

    expect(order.Item).toBeDefined();
    expect(outbox.Item).toBeDefined();

    const orderItem = unmarshall(order.Item!);
    const outboxItem = unmarshall(outbox.Item!);

    expect(orderItem.customerId).toBe("cus_test_atomic");
    expect(orderItem.amountCents).toBe(100);
    expect(outboxItem.status).toBe("PENDING");
    expect(outboxItem.type).toBe("OrderCreated");
    expect(outboxItem.payload.orderId).toBe(orderId);
  });
});
