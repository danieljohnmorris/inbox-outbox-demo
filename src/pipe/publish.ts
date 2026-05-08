import { ConditionalCheckFailedException, UpdateItemCommand } from "@aws-sdk/client-dynamodb";
import { PutEventsCommand } from "@aws-sdk/client-eventbridge";
import { ddb, eb, NAMES } from "../shared/aws.ts";
import type { Envelope } from "../shared/envelope.ts";

export async function publish(record: Record<string, unknown>): Promise<"published" | "skipped"> {
  const envelope: Envelope = {
    id: String(record.outboxId),
    type: String(record.type),
    source: String(record.source),
    occurredAt: String(record.occurredAt),
    data: record.payload as unknown,
  };

  try {
    await ddb.send(
      new UpdateItemCommand({
        TableName: NAMES.outboxTable,
        Key: { outboxId: { S: envelope.id } },
        UpdateExpression: "SET #s = :pub, publishedAt = :p",
        ConditionExpression: "attribute_not_exists(publishedAt)",
        ExpressionAttributeNames: { "#s": "status" },
        ExpressionAttributeValues: {
          ":pub": { S: "PUBLISHED" },
          ":p": { S: new Date().toISOString() },
        },
      }),
    );
  } catch (err) {
    if (err instanceof ConditionalCheckFailedException) return "skipped";
    throw err;
  }

  try {
    await eb.send(
      new PutEventsCommand({
        Entries: [
          {
            EventBusName: NAMES.eventBus,
            Source: envelope.source,
            DetailType: envelope.type,
            Detail: JSON.stringify(envelope),
          },
        ],
      }),
    );
  } catch (err) {
    await ddb
      .send(
        new UpdateItemCommand({
          TableName: NAMES.outboxTable,
          Key: { outboxId: { S: envelope.id } },
          UpdateExpression: "SET #s = :pending REMOVE publishedAt",
          ExpressionAttributeNames: { "#s": "status" },
          ExpressionAttributeValues: { ":pending": { S: "PENDING" } },
        }),
      )
      .catch((rollbackErr) => {
        console.error(
          `[publish] rollback failed for ${envelope.id} - row left as PUBLISHED with no event sent:`,
          rollbackErr,
        );
      });
    throw err;
  }

  return "published";
}
