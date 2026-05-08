import { describe, it, beforeAll, expect } from "vitest";
import {
  DeleteMessageCommand,
  GetQueueUrlCommand,
  PurgeQueueCommand,
  ReceiveMessageCommand,
} from "@aws-sdk/client-sqs";
import { GetItemCommand } from "@aws-sdk/client-dynamodb";
import { unmarshall } from "@aws-sdk/util-dynamodb";
import { createOrder } from "../src/orders/service.ts";
import { publish } from "../src/pipe/publish.ts";
import { processEnvelope } from "../src/payments/consumer.ts";
import { ddb, sqs, NAMES } from "../src/shared/aws.ts";
import type { Envelope } from "../src/shared/envelope.ts";
import { ensureBootstrap } from "./helpers.ts";

let queueUrl: string;

beforeAll(async () => {
  await ensureBootstrap();
  const { QueueUrl } = await sqs.send(new GetQueueUrlCommand({ QueueName: NAMES.queue }));
  if (!QueueUrl) throw new Error("queue url missing");
  queueUrl = QueueUrl;
  await sqs.send(new PurgeQueueCommand({ QueueUrl: queueUrl }));
});

async function receiveOne<T = unknown>(targetEventId: string, attempts = 10): Promise<Envelope<T>> {
  for (let i = 0; i < attempts; i++) {
    const res = await sqs.send(
      new ReceiveMessageCommand({
        QueueUrl: queueUrl,
        MaxNumberOfMessages: 5,
        WaitTimeSeconds: 2,
      }),
    );
    for (const msg of res.Messages ?? []) {
      if (!msg.Body || !msg.ReceiptHandle) continue;
      const env = (JSON.parse(msg.Body) as { detail: Envelope<T> }).detail;
      await sqs.send(
        new DeleteMessageCommand({ QueueUrl: queueUrl, ReceiptHandle: msg.ReceiptHandle }),
      );
      if (env.id === targetEventId) return env;
    }
  }
  throw new Error(`event ${targetEventId} not received within ${attempts} attempts`);
}

describe("end to end", () => {
  it("flows from createOrder through publish, queue, and consumer", async () => {
    const { orderId, eventId } = await createOrder({
      customerId: "cus_e2e",
      amountCents: 5000,
    });

    const pendingRow = await ddb.send(
      new GetItemCommand({ TableName: NAMES.outboxTable, Key: { outboxId: { S: eventId } } }),
    );
    const outcome = await publish(unmarshall(pendingRow.Item!));
    expect(outcome).toBe("published");

    const env = await receiveOne(eventId);
    expect(env.type).toBe("OrderCreated");
    expect((env.data as { orderId: string }).orderId).toBe(orderId);

    const first = await processEnvelope(env);
    const second = await processEnvelope(env);

    expect(first).toBe("processed");
    expect(second).toBe("duplicate");

    const inbox = await ddb.send(
      new GetItemCommand({ TableName: NAMES.inboxTable, Key: { eventId: { S: eventId } } }),
    );
    const inboxRow = unmarshall(inbox.Item!);
    expect(inboxRow.status).toBe("PROCESSED");
  });
});
