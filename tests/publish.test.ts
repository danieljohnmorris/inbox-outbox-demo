import { describe, it, beforeAll, expect } from "vitest";
import { randomUUID } from "node:crypto";
import { GetItemCommand, PutItemCommand } from "@aws-sdk/client-dynamodb";
import { marshall, unmarshall } from "@aws-sdk/util-dynamodb";
import { publish } from "../src/pipe/publish.ts";
import { ddb, NAMES } from "../src/shared/aws.ts";
import { ensureBootstrap } from "./helpers.ts";

beforeAll(async () => {
  await ensureBootstrap();
});

async function seedOutboxRow() {
  const outboxId = randomUUID();
  const orderId = randomUUID();
  const now = new Date().toISOString();
  await ddb.send(
    new PutItemCommand({
      TableName: NAMES.outboxTable,
      Item: marshall({
        outboxId,
        type: "OrderCreated",
        source: "orders",
        occurredAt: now,
        status: "PENDING",
        payload: { orderId, customerId: "cus_pub_test", amountCents: 1 },
      }),
    }),
  );
  return { outboxId, orderId };
}

describe("pipe.publish", () => {
  it("publishes a pending row and marks it PUBLISHED", async () => {
    const { outboxId } = await seedOutboxRow();

    const outcome = await publish({
      outboxId,
      type: "OrderCreated",
      source: "orders",
      occurredAt: new Date().toISOString(),
      payload: { orderId: "x", customerId: "c", amountCents: 1 },
    });

    expect(outcome).toBe("published");

    const after = await ddb.send(
      new GetItemCommand({ TableName: NAMES.outboxTable, Key: { outboxId: { S: outboxId } } }),
    );
    const row = unmarshall(after.Item!);
    expect(row.status).toBe("PUBLISHED");
    expect(typeof row.publishedAt).toBe("string");
  });

  it("is idempotent: a second call on the same row returns 'skipped'", async () => {
    const { outboxId } = await seedOutboxRow();
    const record = {
      outboxId,
      type: "OrderCreated",
      source: "orders",
      occurredAt: new Date().toISOString(),
      payload: { orderId: "x", customerId: "c", amountCents: 1 },
    };

    const first = await publish(record);
    const second = await publish(record);
    const third = await publish(record);

    expect(first).toBe("published");
    expect(second).toBe("skipped");
    expect(third).toBe("skipped");
  });
});
