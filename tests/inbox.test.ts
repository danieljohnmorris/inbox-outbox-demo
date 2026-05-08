import { describe, it, beforeAll, expect } from "vitest";
import { randomUUID } from "node:crypto";
import { claim, markProcessed } from "../src/payments/inbox.ts";
import { GetItemCommand } from "@aws-sdk/client-dynamodb";
import { unmarshall } from "@aws-sdk/util-dynamodb";
import { ddb, NAMES } from "../src/shared/aws.ts";
import { ensureBootstrap } from "./helpers.ts";

beforeAll(async () => {
  await ensureBootstrap();
});

describe("inbox.claim", () => {
  it("returns 'claimed' once and 'leased' while the lease is active", async () => {
    const eventId = randomUUID();

    const first = await claim(eventId, "OrderCreated");
    const second = await claim(eventId, "OrderCreated");
    const third = await claim(eventId, "OrderCreated");

    expect(first.kind).toBe("claimed");
    expect(second.kind).toBe("leased");
    expect(third.kind).toBe("leased");
  });

  it("returns 'processed' after markProcessed and stays that way", async () => {
    const eventId = randomUUID();
    const owned = await claim(eventId, "OrderCreated");
    expect(owned.kind).toBe("claimed");
    await markProcessed(eventId);

    const reclaim = await claim(eventId, "OrderCreated");
    expect(reclaim.kind).toBe("processed");

    const res = await ddb.send(
      new GetItemCommand({ TableName: NAMES.inboxTable, Key: { eventId: { S: eventId } } }),
    );
    const item = unmarshall(res.Item!);
    expect(item.status).toBe("PROCESSED");
    expect(typeof item.processedAt).toBe("string");
    expect(item.expiresAt).toBeUndefined();
  });

  it("allows reclaim once the lease has expired", async () => {
    const eventId = randomUUID();
    // 1ms lease so it expires before the next call.
    const first = await claim(eventId, "OrderCreated", 0.001);
    await new Promise((r) => setTimeout(r, 30));
    const second = await claim(eventId, "OrderCreated", 30);

    expect(first.kind).toBe("claimed");
    expect(second.kind).toBe("claimed");
  });
});
