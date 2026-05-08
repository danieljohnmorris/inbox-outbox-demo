import {
  DeleteMessageCommand,
  GetQueueUrlCommand,
  ReceiveMessageCommand,
} from "@aws-sdk/client-sqs";
import { sqs, NAMES } from "../shared/aws.ts";
import type { Envelope, OrderCreated } from "../shared/envelope.ts";
import { claim, markProcessed } from "./inbox.ts";

export type ProcessOutcome = "processed" | "duplicate" | "in-flight";

async function handleOrderCreated(data: OrderCreated) {
  console.log(`[payments] charging ${data.customerId} ${data.amountCents}c for order ${data.orderId}`);
}

export async function processEnvelope(env: Envelope): Promise<ProcessOutcome> {
  const result = await claim(env.id, env.type);
  if (result.kind === "processed") return "duplicate";
  if (result.kind === "leased") return "in-flight";

  if (env.type === "OrderCreated") {
    await handleOrderCreated(env.data as OrderCreated);
  }
  await markProcessed(env.id);
  return "processed";
}

function parseEnvelope(body: string): Envelope | null {
  try {
    const ebMessage = JSON.parse(body) as { detail?: Envelope };
    if (!ebMessage?.detail?.id || !ebMessage.detail.type) return null;
    return ebMessage.detail;
  } catch {
    return null;
  }
}

async function run() {
  const { QueueUrl } = await sqs.send(new GetQueueUrlCommand({ QueueName: NAMES.queue }));
  if (!QueueUrl) throw new Error("queue url missing");
  console.log(`[payments] consuming ${QueueUrl}`);

  while (true) {
    const res = await sqs.send(
      new ReceiveMessageCommand({
        QueueUrl,
        MaxNumberOfMessages: 5,
        WaitTimeSeconds: 5,
      }),
    );
    for (const msg of res.Messages ?? []) {
      if (!msg.Body || !msg.ReceiptHandle) continue;

      const env = parseEnvelope(msg.Body);
      if (!env) {
        console.warn(`[payments] dropping malformed message ${msg.MessageId}`);
        await sqs.send(new DeleteMessageCommand({ QueueUrl, ReceiptHandle: msg.ReceiptHandle }));
        continue;
      }

      try {
        const outcome = await processEnvelope(env);
        if (outcome === "in-flight") {
          console.log(`[payments] ${env.id} is leased by another worker, leaving on queue`);
          continue; // do not delete - SQS visibility timeout will redeliver
        }
        if (outcome === "duplicate") {
          console.log(`[payments] duplicate ${env.id}, skipping`);
        }
        await sqs.send(new DeleteMessageCommand({ QueueUrl, ReceiptHandle: msg.ReceiptHandle }));
      } catch (err) {
        console.error(`[payments] processing failed for ${env.id}, leaving on queue`, err);
      }
    }
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  run().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
