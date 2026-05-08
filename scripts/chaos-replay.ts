import { ScanCommand } from "@aws-sdk/client-dynamodb";
import { unmarshall } from "@aws-sdk/util-dynamodb";
import { PutEventsCommand } from "@aws-sdk/client-eventbridge";
import { ddb, eb, NAMES } from "../src/shared/aws.ts";

async function main() {
  const res = await ddb.send(
    new ScanCommand({
      TableName: NAMES.outboxTable,
      FilterExpression: "#s = :s",
      ExpressionAttributeNames: { "#s": "status" },
      ExpressionAttributeValues: { ":s": { S: "PUBLISHED" } },
    }),
  );
  const item = (res.Items ?? []).map((i) => unmarshall(i as Parameters<typeof unmarshall>[0]))[0];
  if (!item) {
    console.error("no published outbox items to replay - create an order and let the pipe publish it first");
    process.exit(1);
  }
  const envelope = {
    id: item.outboxId,
    type: item.type,
    source: item.source,
    occurredAt: item.occurredAt,
    data: item.payload,
  };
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
  console.log(`replayed ${envelope.type} ${envelope.id} - payments should log a duplicate`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
